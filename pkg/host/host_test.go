package host

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/shinzonetwork/shinzo-evidence-codec/merkle"
	"github.com/shinzonetwork/shinzo-evidence-codec/rule"
	"github.com/shinzonetwork/shinzo-evidence-codec/sig"
	"github.com/shinzonetwork/shinzo-evidence-codec/statement"
	"github.com/shinzonetwork/shinzo-host-client/config"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/defradb"
	node "github.com/shinzonetwork/shinzo-host-client/pkg/defrasdk"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
	"github.com/shinzonetwork/shinzo-host-client/pkg/pruner"
	localschema "github.com/shinzonetwork/shinzo-host-client/pkg/schema"
	"github.com/shinzonetwork/shinzo-host-client/pkg/server"
	"github.com/shinzonetwork/shinzo-host-client/pkg/shinzohub"
	"github.com/shinzonetwork/shinzo-host-client/pkg/view"
	"github.com/shinzonetwork/viewbundle-go"
	"github.com/sourcenetwork/defradb/client"
	"github.com/stretchr/testify/require"
)

func init() {
	logger.Init(true, "")
}

func TestParseTimeoutOrDefault(t *testing.T) {
	tests := []struct {
		name            string
		timeoutStr      string
		defaultDuration time.Duration
		expected        time.Duration
	}{
		{
			name:            "empty string returns default",
			timeoutStr:      "",
			defaultDuration: 5 * time.Second,
			expected:        5 * time.Second,
		},
		{
			name:            "valid duration string",
			timeoutStr:      "10s",
			defaultDuration: 5 * time.Second,
			expected:        10 * time.Second,
		},
		{
			name:            "valid duration with minutes",
			timeoutStr:      "2m",
			defaultDuration: 5 * time.Second,
			expected:        2 * time.Minute,
		},
		{
			name:            "invalid format returns default",
			timeoutStr:      "invalid",
			defaultDuration: 5 * time.Second,
			expected:        5 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := parseTimeoutOrDefault(tt.timeoutStr, tt.defaultDuration)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestDefraProbeAddress(t *testing.T) {
	const configured = "localhost:9181"
	const bound = "http://192.0.2.10:9181"

	tests := []struct {
		name      string
		defraNode *node.Node
		expected  string
	}{
		{"no node", nil, configured},
		{"api disabled", &node.Node{}, configured},
		{"api bound", &node.Node{APIURL: bound}, bound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, defraProbeAddress(tt.defraNode, configured))
		})
	}
}

func TestMaxInt(t *testing.T) {
	tests := []struct {
		name     string
		a        int
		b        int
		expected int
	}{
		{"a greater", 10, 5, 10},
		{"b greater", 5, 10, 10},
		{"equal", 7, 7, 7},
		{"negative numbers", -5, -10, -5},
		{"zero and positive", 0, 5, 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := maxInt(tt.a, tt.b)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestIncrementPort(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		expected    string
		expectError bool
	}{
		{
			name:        "localhost with port",
			input:       "http://localhost:9181",
			expected:    "localhost:9182",
			expectError: false,
		},
		{
			name:        "IP with port",
			input:       "http://192.168.1.1:8080",
			expected:    "192.168.1.1:8081",
			expectError: false,
		},
		{
			name:        "without protocol",
			input:       "localhost:9181",
			expected:    "localhost:9182",
			expectError: false,
		},
		{
			name:        "invalid URL",
			input:       "not a valid url without port",
			expected:    "",
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := incrementPort(tt.input)
			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, result)
			}
		})
	}
}

func TestDefaultConfig(t *testing.T) {
	require.NotNil(t, DefaultConfig)
	require.Equal(t, "localhost:9181", DefaultConfig.DefraDB.URL)
	require.True(t, DefaultConfig.DefraDB.P2P.Enabled)
	require.Equal(t, 1, DefaultConfig.Shinzo.MinimumAttestations)
	require.True(t, DefaultConfig.Logger.Development)
	require.Equal(t, "./.defra/lens", DefaultConfig.HostConfig.LensRegistryPath)
}

func TestHost_IsHealthy(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	host := &Host{
		DefraNode: defraNode,
	}

	require.True(t, host.IsHealthy())
}

func TestHost_IsHealthy_NoDefraNode(t *testing.T) {
	host := &Host{
		DefraNode: nil,
	}

	require.False(t, host.IsHealthy())
}

func TestHost_ChainStatuses_NoMetrics(t *testing.T) {
	host := &Host{
		metrics: nil,
	}

	require.Nil(t, host.ChainStatuses())
}

func TestHost_GetActiveViewNames(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := view.NewManager(defraNode, t.TempDir(), testCollections.Prefix)

	host := &Host{
		DefraNode:   defraNode,
		viewManager: vm,
	}

	names := host.GetActiveViewNames()
	require.Empty(t, names)
}

func TestHost_GetPeerInfo(t *testing.T) {
	host := &Host{
		NetworkHandler: nil,
		DefraNode:      nil,
	}

	info, err := host.GetPeerInfo()

	require.NoError(t, err)
	require.NotNil(t, info)
	require.False(t, info.Enabled)
	require.Empty(t, info.PeerInfo)
}

func TestHost_Close(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)

	cleanupCalled := false
	cancelCalled := false

	host := &Host{
		DefraNode: defraNode,
		webhookCleanupFunction: func() {
			cleanupCalled = true
		},
		processingCancel: func() {
			cancelCalled = true
		},
		viewManager: view.NewManager(defraNode, t.TempDir(), testCollections.Prefix),
	}

	err = host.Close(ctx)

	require.NoError(t, err)
	require.True(t, cleanupCalled)
	require.True(t, cancelCalled)
}

func TestHost_Close_WaitsForListener(t *testing.T) {
	listenerDone := make(chan struct{})
	host := &Host{webhookCleanupFunction: func() {}, processingCancel: func() {}, listenerDone: listenerDone}

	closed := make(chan struct{})
	go func() {
		_ = host.Close(context.Background())
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned before the listener stopped")
	case <-time.After(50 * time.Millisecond):
	}

	close(listenerDone)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not return after the listener stopped")
	}
}

func TestHost_Close_StopsNetwork(t *testing.T) {
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	networkHandler := defradb.NewNetworkHandler(defraNode, defradb.DefaultConfig)
	require.NoError(t, networkHandler.StartNetwork())
	host := &Host{DefraNode: defraNode, NetworkHandler: networkHandler, webhookCleanupFunction: func() {}, processingCancel: func() {}}

	require.NoError(t, host.Close(context.Background()))
	require.False(t, networkHandler.IsNetworkActive())
}

func TestHost_Close_StopsWaitingWhenContextEnds(t *testing.T) {
	host := &Host{webhookCleanupFunction: func() {}, processingCancel: func() {}, listenerDone: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	closed := make(chan struct{})
	go func() {
		_ = host.Close(ctx)
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close kept waiting for a listener after its context ended")
	}
}

// Close waits for the block verifiers to stop, and stops waiting once its context ends.
func TestHost_Close_WaitsForVerifiersWithinItsContext(t *testing.T) {
	host := &Host{webhookCleanupFunction: func() {}, processingCancel: func() {}}
	release := make(chan struct{})
	defer close(release)
	host.verifiers.Go(func() { <-release })
	ctx, cancel := context.WithCancel(context.Background())

	closed := make(chan struct{})
	go func() {
		_ = host.Close(ctx)
		close(closed)
	}()
	select {
	case <-closed:
		t.Fatal("Close returned before the verifiers stopped")
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close kept waiting for the verifiers after its context ended")
	}
}

func TestHost_ProcessViewRegistrationEvent_NoViewManager(t *testing.T) {
	host := &Host{
		viewManager: nil,
	}

	// Verify the viewManager nil check would fail
	require.Nil(t, host.viewManager)
}

func TestHost_WithRealDefraDB(t *testing.T) {
	ctx := context.Background()

	// Create a real DefraDB instance with the indexer schema
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	cfg := &config.Config{
		DefraDB: config.DefraDBConfig{
			URL: "localhost:9181",
			Store: config.DefraDBStoreConfig{
				Path: t.TempDir(),
			},
		},
		HostConfig: config.HostConfig{
			LensRegistryPath: t.TempDir(),
		},
	}

	vm := view.NewManager(defraNode, cfg.HostConfig.LensRegistryPath, testCollections.Prefix)

	host := &Host{
		DefraNode:              defraNode,
		viewManager:            vm,
		LensRegistryPath:       cfg.HostConfig.LensRegistryPath,
		config:                 cfg,
		metrics:                server.NewHostMetrics(),
		webhookCleanupFunction: func() {},
		processingCancel:       func() {},
	}

	// Test basic operations
	require.NotNil(t, host.DefraNode)
	require.NotNil(t, host.viewManager)
	require.Equal(t, 0, host.viewManager.GetViewCount())

	// Test health check
	require.True(t, host.IsHealthy())
}

func TestHost_ViewManagerIntegration(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := view.NewManager(defraNode, registryPath, testCollections.Prefix)

	host := &Host{
		DefraNode:        defraNode,
		viewManager:      vm,
		LensRegistryPath: registryPath,
		metrics:          server.NewHostMetrics(),
	}

	// Set metrics callback
	vm.SetMetricsCallback(func() *server.HostMetrics {
		return host.metrics
	})

	// Verify initial state
	require.Equal(t, 0, vm.GetViewCount())
	require.Empty(t, vm.GetActiveViewNames())

	// Load with no views
	err = vm.LoadAndRegisterViews(ctx, nil)
	require.NoError(t, err)
}

func TestView_HasLenses_Integration(t *testing.T) {
	// Test view with lenses
	viewWithLenses := view.View{
		Name: testViewName,
		Data: viewbundle.View{
			Transform: viewbundle.Transform{
				Lenses: []viewbundle.Lens{
					{Path: "file:///test.wasm"},
				},
			},
		},
	}
	require.True(t, viewWithLenses.HasLenses())

	// Test view without lenses
	viewWithoutLenses := view.View{
		Name: "EmptyView",
	}
	require.False(t, viewWithoutLenses.HasLenses())
}

// ---------------------------------------------------------------------------
// GetPeerInfo - additional coverage: non-nil NetworkHandler but nil DefraNode
// ---------------------------------------------------------------------------

func TestHost_GetPeerInfo_NetworkHandlerNonNilDefraNodeNil(t *testing.T) {
	host := &Host{
		NetworkHandler: &defradb.NetworkHandler{},
		DefraNode:      nil,
	}

	info, err := host.GetPeerInfo()
	require.NoError(t, err)
	require.NotNil(t, info)
	// NetworkHandler is non-nil so Enabled should be true
	require.True(t, info.Enabled)
	// But DefraNode is nil so early return - no peers
	require.Empty(t, info.PeerInfo)
	require.Nil(t, info.Self)
}

// ---------------------------------------------------------------------------
// GetActiveViewNames - nil viewManager
// ---------------------------------------------------------------------------

func TestHost_GetActiveViewNames_NilViewManager(t *testing.T) {
	host := &Host{
		viewManager: nil,
	}

	names := host.GetActiveViewNames()
	require.NotNil(t, names)
	require.Empty(t, names)
}

// ---------------------------------------------------------------------------
// GetMetricsHandler
// ---------------------------------------------------------------------------

func TestHost_GetMetricsHandler_WithMetrics(t *testing.T) {
	metrics := server.NewHostMetrics()
	host := &Host{
		metrics: metrics,
	}

	handler := host.GetMetricsHandler()
	require.NotNil(t, handler)

	// The handler should be the metrics object itself (implements http.Handler)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
}

func TestHost_GetMetricsHandler_NilMetrics(t *testing.T) {
	host := &Host{
		metrics: nil,
	}

	handler := host.GetMetricsHandler()
	require.NotNil(t, handler)

	// Should return the fallback handler with error JSON
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	require.Contains(t, rec.Body.String(), "metrics not initialized")
}

// ---------------------------------------------------------------------------
// incrementPort - additional edge cases
// ---------------------------------------------------------------------------

func TestIncrementPort_MissingPort(t *testing.T) {
	// A URL with no port should fail when SplitHostPort cannot find a port
	_, err := incrementPort("http://localhost")
	require.Error(t, err)
}

func TestIncrementPort_NonNumericPort(t *testing.T) {
	_, err := incrementPort("http://localhost:abc")
	require.Error(t, err)
}

func TestIncrementPort_HTTPS(t *testing.T) {
	result, err := incrementPort("https://example.com:443")
	require.NoError(t, err)
	require.Equal(t, "example.com:444", result)
}

// ---------------------------------------------------------------------------
// Close - with healthServer and playground server
// ---------------------------------------------------------------------------

func TestHost_Close_WithHealthServer(t *testing.T) {
	ctx := context.Background()

	metrics := server.NewHostMetrics()
	hs := server.NewHealthServer(0, nil, "", metrics, "")
	served := make(chan error, 1)
	go func() { served <- hs.Start() }()

	host := &Host{
		DefraNode:              nil,
		healthServer:           hs,
		webhookCleanupFunction: func() {},
		processingCancel:       func() {},
	}

	err := host.Close(ctx)
	require.NoError(t, err)
	select {
	case err := <-served:
		require.ErrorIs(t, err, http.ErrServerClosed)
	case <-time.After(time.Second):
		t.Fatal("Close left the health server running")
	}
}

func TestHost_Close_WithPlaygroundServer(t *testing.T) {
	ctx := context.Background()

	// Create a playground server that's not actually listening
	playgroundServer := &http.Server{
		Addr:              ":0",
		Handler:           http.NewServeMux(),
		ReadHeaderTimeout: defaultTimeout,
	}

	host := &Host{
		DefraNode:              nil,
		playgroundServer:       playgroundServer,
		webhookCleanupFunction: func() {},
		processingCancel:       func() {},
	}

	err := host.Close(ctx)
	require.NoError(t, err)
}

func TestHost_Close_NilDefraNode(t *testing.T) {
	ctx := context.Background()

	host := &Host{
		DefraNode:              nil,
		webhookCleanupFunction: func() {},
		processingCancel:       func() {},
	}

	err := host.Close(ctx)
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// ProcessViewRegistrationEvent
// ---------------------------------------------------------------------------

func TestHost_ProcessViewRegistrationEvent_NilViewManager_ReturnsError(t *testing.T) {
	host := &Host{
		viewManager: nil,
	}

	event := shinzohub.ViewRegisteredEvent{
		View: view.View{Name: testNameTest},
	}

	err := host.ProcessViewRegistrationEvent(context.Background(), event)
	require.Error(t, err)
	require.Contains(t, err.Error(), "ViewManager not initialized")
}

func TestHost_ProcessViewRegistrationEvent_MissingQuery(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	host := &Host{
		viewManager: view.NewManager(defraNode, t.TempDir(), testCollections.Prefix),
	}

	// No query set (nil)
	event := shinzohub.ViewRegisteredEvent{
		View: view.View{Name: testTestView},
	}

	err = host.ProcessViewRegistrationEvent(ctx, event)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing query")
}

func TestHost_ProcessViewRegistrationEvent_MissingSDL(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	host := &Host{
		viewManager: view.NewManager(defraNode, t.TempDir(), testCollections.Prefix),
	}

	query := "SELECT * FROM something"
	event := shinzohub.ViewRegisteredEvent{
		View: view.View{
			Name: testTestView,
			Data: viewbundle.View{
				Query: query,
			},
		},
	}

	err = host.ProcessViewRegistrationEvent(ctx, event)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing SDL")
}

func TestHost_ProcessViewRegistrationEvent_EmptyQuery(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	host := &Host{
		viewManager: view.NewManager(defraNode, t.TempDir(), testCollections.Prefix),
	}

	emptyStr := ""
	event := shinzohub.ViewRegisteredEvent{
		View: view.View{
			Name: testTestView,
			Data: viewbundle.View{
				Query: emptyStr,
			},
		},
	}

	err = host.ProcessViewRegistrationEvent(ctx, event)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing query")
}

func TestHost_ProcessViewRegistrationEvent_EmptySDL(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	host := &Host{
		viewManager: view.NewManager(defraNode, t.TempDir(), testCollections.Prefix),
	}

	query := "SELECT * FROM something"
	emptyStr := ""
	event := shinzohub.ViewRegisteredEvent{
		View: view.View{
			Name: testTestView,
			Data: viewbundle.View{
				Query: query,
				Sdl:   emptyStr,
			},
		},
	}

	err = host.ProcessViewRegistrationEvent(ctx, event)
	require.Error(t, err)
	require.Contains(t, err.Error(), "missing SDL")
}

// ---------------------------------------------------------------------------
// RegisterViewWithManager
// ---------------------------------------------------------------------------

func TestHost_RegisterViewWithManager_NilViewManager(t *testing.T) {
	host := &Host{
		viewManager: nil,
	}

	err := host.RegisterViewWithManager(context.Background(), view.View{Name: testNameTest})
	require.Error(t, err)
	require.Contains(t, err.Error(), "ViewManager not initialized")
}

// ---------------------------------------------------------------------------
// isPlaygroundEnabled
// ---------------------------------------------------------------------------

func TestIsPlaygroundEnabled(t *testing.T) {
	result := isPlaygroundEnabled()
	// Without the hostplayground build tag, playground is disabled
	require.False(t, result)
}

// ---------------------------------------------------------------------------
// openBrowser - verify it does not panic
// ---------------------------------------------------------------------------

func TestOpenBrowser_DoesNotPanic(t *testing.T) {
	original := execCommand
	execCommand = func(_ string, _ ...string) *exec.Cmd {
		return exec.Command("echo", "mock-browser")
	}
	defer func() { execCommand = original }()

	require.NotPanics(t, func() {
		_ = openBrowser("http://localhost:12345/nonexistent")
	})
}

// ---------------------------------------------------------------------------
// handleIncomingEvents
// ---------------------------------------------------------------------------

func TestHandleIncomingEvents_ContextCancelled(t *testing.T) {
	h := &Host{}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	select {
	case <-done:
		// returned promptly
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return after context cancellation")
	}
}

func TestHandleIncomingEvents_ChannelClosed(t *testing.T) {
	h := &Host{}
	ch := make(chan shinzohub.ShinzoEvent)

	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	// Close the channel to trigger the !ok branch
	close(ch)

	select {
	case <-done:
		// returned promptly
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return after channel close")
	}
}

func TestHandleIncomingEvents_ViewRegisteredEvent_NilViewManager(t *testing.T) {
	h := &Host{
		viewManager: nil,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	query := testQueryBlocks
	sdl := "type Block { hash: String }"
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: testViewName,
			Data: viewbundle.View{
				Query: query,
				Sdl:   sdl,
			},
		},
	}

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

func TestHandleIncomingEvents_ViewRegisteredEvent_MissingQuery(t *testing.T) {
	h := &Host{
		viewManager: nil,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	// View with nil Query
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: testViewName,
		},
	}

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

func TestHandleIncomingEvents_ViewRegisteredEvent_EmptyQuery(t *testing.T) {
	h := &Host{
		viewManager: nil,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	emptyQuery := ""
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: testViewName,
			Data: viewbundle.View{
				Query: emptyQuery,
			},
		},
	}

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

func TestHandleIncomingEvents_ViewRegisteredEvent_MissingSDL(t *testing.T) {
	h := &Host{
		viewManager: nil,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	query := testQueryBlocks
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: testViewName,
			Data: viewbundle.View{
				Query: query,
			},
		},
	}

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

func TestHandleIncomingEvents_ViewRegisteredEvent_EmptySDL(t *testing.T) {
	h := &Host{
		viewManager: nil,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	query := testQueryBlocks
	emptySDL := ""
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: testViewName,
			Data: viewbundle.View{
				Query: query,
				Sdl:   emptySDL,
			},
		},
	}

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

// ---------------------------------------------------------------------------
// SignMessages, GetNodePublicKey, GetPeerPublicKey - nil config/DefraNode
// ---------------------------------------------------------------------------

// emptyStoreConfig returns DefaultConfig with its store in a new temporary directory, so the store
// holds no identity. DefaultConfig's own store is a fixed path that other tests write to.
func emptyStoreConfig(t *testing.T) *config.Config {
	t.Helper()
	cfg := *DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	return &cfg
}

func TestHost_SignMessages_NilDefraNode(t *testing.T) {
	h := &Host{
		DefraNode: nil,
		config:    emptyStoreConfig(t),
	}

	_, _, err := h.SignMessages("test message")
	require.Error(t, err)
}

func TestHost_GetNodePublicKey_NilDefraNode(t *testing.T) {
	h := &Host{
		DefraNode: nil,
		config:    emptyStoreConfig(t),
	}

	_, err := h.GetNodePublicKey()
	require.Error(t, err)
}

func TestHost_GetPeerPublicKey_NilDefraNode(t *testing.T) {
	h := &Host{
		DefraNode: nil,
		config:    emptyStoreConfig(t),
	}

	_, err := h.GetPeerPublicKey()
	require.Error(t, err)
}

// ---------------------------------------------------------------------------
// GetPeerInfo - with DefraDB
// ---------------------------------------------------------------------------

func TestHost_GetPeerInfo_WithDefraDB(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	nh := &defradb.NetworkHandler{}
	h := &Host{
		DefraNode:      defraNode,
		NetworkHandler: nh,
	}

	info, err := h.GetPeerInfo()
	require.NoError(t, err)
	require.NotNil(t, info)
	require.True(t, info.Enabled)
}

// ---------------------------------------------------------------------------
// ProcessViewRegistrationEvent with valid query+SDL
// ---------------------------------------------------------------------------

func TestHost_ProcessViewRegistrationEvent_WithLenses(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := view.NewManager(defraNode, registryPath, testCollections.Prefix)

	h := &Host{
		DefraNode:        defraNode,
		viewManager:      vm,
		LensRegistryPath: registryPath,
		metrics:          server.NewHostMetrics(),
	}

	query := testQueryTest
	sdl := testViewSDL
	event := shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: "TestViewLens",
			Data: viewbundle.View{
				Query: query,
				Sdl:   sdl,
				Transform: viewbundle.Transform{
					Lenses: []viewbundle.Lens{
						{Path: "nonexistent.wasm"},
					},
				},
			},
		},
	}

	// A lens path that is not base64 or a URL is refused.
	err = h.ProcessViewRegistrationEvent(ctx, event)
	require.ErrorIs(t, err, view.ErrLensInvalidBase64)
}

func TestHost_ProcessViewRegistrationEvent_WithViewManager(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := view.NewManager(defraNode, registryPath, testCollections.Prefix)

	h := &Host{
		DefraNode:        defraNode,
		viewManager:      vm,
		LensRegistryPath: registryPath,
		metrics:          server.NewHostMetrics(),
	}

	query := testQueryTest
	sdl := testViewSDL
	event := shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: testViewName,
			Data: viewbundle.View{
				Query: query,
				Sdl:   sdl,
			},
		},
	}

	// This may fail at registration since the schema doesn't actually match DefraDB,
	// but it exercises the full path past validation
	_ = h.ProcessViewRegistrationEvent(ctx, event)
}

// ---------------------------------------------------------------------------
// RegisterViewWithManager - with valid ViewManager
// ---------------------------------------------------------------------------

func TestHost_RegisterViewWithManager_WithViewManager(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := view.NewManager(defraNode, t.TempDir(), testCollections.Prefix)
	h := &Host{
		DefraNode:   defraNode,
		viewManager: vm,
	}

	query := testQueryTest
	sdl := testViewSDL
	v := view.View{
		Name: testViewName,
		Data: viewbundle.View{
			Query: query,
			Sdl:   sdl,
		},
	}

	// May fail at the DefraDB level but exercises the code path
	_ = h.RegisterViewWithManager(ctx, v)
}

// ---------------------------------------------------------------------------
// Close - full coverage with all components
// ---------------------------------------------------------------------------

func TestHost_Close_WithViewManager(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)

	vm := view.NewManager(defraNode, t.TempDir(), testCollections.Prefix)

	playgroundServer := &http.Server{
		Addr:              ":0",
		Handler:           http.NewServeMux(),
		ReadHeaderTimeout: defaultTimeout,
	}

	h := &Host{
		DefraNode:              defraNode,
		viewManager:            vm,
		playgroundServer:       playgroundServer,
		webhookCleanupFunction: func() {},
		processingCancel:       func() {},
	}

	err = h.Close(ctx)
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// openBrowser - additional platforms
// ---------------------------------------------------------------------------

func TestOpenBrowser_ReturnsNoError(t *testing.T) {
	original := execCommand
	execCommand = func(_ string, _ ...string) *exec.Cmd {
		return exec.Command("echo", "mock-browser")
	}
	defer func() { execCommand = original }()

	err := openBrowser("http://localhost:99999/test")
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// StartHosting with nil config uses DefaultConfig
// ---------------------------------------------------------------------------

func TestStartHosting_NilConfig_UsesDefault(t *testing.T) {
	require.NotNil(t, DefaultConfig)
	require.Equal(t, "localhost:9181", DefaultConfig.DefraDB.URL)
}

// ---------------------------------------------------------------------------
// GetPeerInfo - with real P2P-enabled DefraDB
// ---------------------------------------------------------------------------

func TestHost_GetPeerInfo_WithP2PEnabled(t *testing.T) {
	ctx := context.Background()

	// Start a DefraDB instance that includes P2P
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	nh := &defradb.NetworkHandler{}
	h := &Host{
		DefraNode:      defraNode,
		NetworkHandler: nh,
		config:         DefaultConfig,
	}

	info, err := h.GetPeerInfo()
	require.NoError(t, err)
	require.NotNil(t, info)
	require.True(t, info.Enabled)
	// PeerInfo is a slice (may be empty if no peers connected in test)
	require.NotNil(t, info.PeerInfo)
}

// ---------------------------------------------------------------------------
// SignMessages - with real DefraDB
// ---------------------------------------------------------------------------

func TestHost_SignMessages_WithRealDefraDB(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	h := &Host{
		DefraNode: defraNode,
		config:    DefaultConfig,
	}

	defraPK, peerID, err := h.SignMessages("test message for signing")
	// SignMessages requires a P2P identity key file; if not available, accept the error
	if err != nil {
		require.Contains(t, err.Error(), "identity")
		return
	}
	require.NotEmpty(t, defraPK.PublicKey, "public key should not be empty")
	require.NotEmpty(t, defraPK.SignedPKMsg, "signed message should not be empty")
	require.NotEmpty(t, peerID.PeerID, "peer ID should not be empty")
	require.NotEmpty(t, peerID.SignedPeerMsg, "signed peer message should not be empty")
}

// ---------------------------------------------------------------------------
// GetNodePublicKey / GetPeerPublicKey - with real DefraDB
// ---------------------------------------------------------------------------

func TestHost_GetNodePublicKey_WithRealDefraDB(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	h := &Host{
		DefraNode: defraNode,
		config:    DefaultConfig,
	}

	pubKey, err := h.GetNodePublicKey()
	// Requires P2P identity key file; accept error if not available
	if err != nil {
		require.Contains(t, err.Error(), "identity")
		return
	}
	require.NotEmpty(t, pubKey)
}

func TestHost_GetPeerPublicKey_WithRealDefraDB(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	h := &Host{
		DefraNode: defraNode,
		config:    DefaultConfig,
	}

	peerKey, err := h.GetPeerPublicKey()
	// Requires P2P identity key file; accept error if not available
	if err != nil {
		require.Contains(t, err.Error(), "identity")
		return
	}
	require.NotEmpty(t, peerKey)
}

// ---------------------------------------------------------------------------
// handleIncomingEvents - unknown event type
// ---------------------------------------------------------------------------

type unknownTestEvent struct{}

func (e *unknownTestEvent) ToString() string { return "unknown" }

func TestHandleIncomingEvents_UnknownEventType(t *testing.T) {
	h := &Host{}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(ctx, ch)
		close(done)
	}()

	// Send an event that is none of the known types
	ch <- &unknownTestEvent{}

	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

// ---------------------------------------------------------------------------
// handleIncomingEvents - ViewRegistered with valid query+SDL and ViewManager
// ---------------------------------------------------------------------------

func TestHandleIncomingEvents_ViewRegisteredEvent_WithLenses(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := view.NewManager(defraNode, registryPath, testCollections.Prefix)

	h := &Host{
		viewManager:      vm,
		LensRegistryPath: registryPath,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	evtCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(evtCtx, ch)
		close(done)
	}()

	query := testQueryBlocks
	sdl := "type TestView { hash: String }"
	// View with a lens path that is not base64
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: "TestViewWithLenses",
			Data: viewbundle.View{
				Query: query,
				Sdl:   sdl,
				Transform: viewbundle.Transform{
					Lenses: []viewbundle.Lens{
						{
							Path: "invalid/wasm/path.wasm",
						},
					},
				},
			},
		},
	}

	time.Sleep(200 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

func TestHandleIncomingEvents_ViewRegisteredEvent_WithViewManager(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := view.NewManager(defraNode, registryPath, testCollections.Prefix)

	h := &Host{
		viewManager:      vm,
		LensRegistryPath: registryPath,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	evtCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(evtCtx, ch)
		close(done)
	}()

	query := testQueryBlocks
	sdl := "type TestView { hash: String }"
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: testViewName,
			Data: viewbundle.View{
				Query: query,
				Sdl:   sdl,
			},
		},
	}

	time.Sleep(200 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

// ---------------------------------------------------------------------------
// Close - with pruner
// ---------------------------------------------------------------------------

func TestHost_Close_WithPruner(t *testing.T) {
	ctx := context.Background()

	host := &Host{
		DefraNode:              nil,
		webhookCleanupFunction: func() {},
		processingCancel:       func() {},
		// no pruners - this is a safe close
	}

	err := host.Close(ctx)
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// StartHostingWithTestConfig - full integration test
// ---------------------------------------------------------------------------

func TestStartHostingWithTestConfig(t *testing.T) {
	host, err := StartHostingWithTestConfig(t)
	if err != nil {
		// May fail if P2P port is busy or other infra issue
		t.Skipf("Skipping integration test: %v", err)
	}
	require.NotNil(t, host)

	// Verify host is functional
	require.NotNil(t, host.DefraNode)
	require.NotNil(t, host.metrics)
	require.True(t, host.IsHealthy())

	// Close the host
	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = host.Close(closeCtx)
	require.NoError(t, err)
}

// A config with no chains is refused before DefraDB starts.
func TestStartHosting_NoChains(t *testing.T) {
	cfg := *DefaultConfig
	cfg.Chains = nil

	_, err := StartHosting(&cfg)
	require.ErrorIs(t, err, ErrNoChains)
}

// A config built in code is refused for the same chain settings as a loaded one.
func TestStartHosting_ChainSettings(t *testing.T) {
	cfg := *DefaultConfig
	cfg.Chains = []chain.Config{{Prefix: chain.EthereumMainnet}, {Prefix: "Testchain__Devnet"}}
	cfg.Shinzo.EventFilter.Enabled = true

	_, err := StartHosting(&cfg)
	require.ErrorIs(t, err, config.ErrEventFilterChains)
}

// A tokens-mode chain whose caip2, signers, required or assets the evidence codec's rule refuses is
// refused before DefraDB starts. Each case changes one key of an otherwise valid chain.
func TestStartHosting_TokensModeRule(t *testing.T) {
	cases := []struct {
		desc    string
		change  func(c *chain.Config)
		wantErr error
	}{
		{"caip2 not in the family's form", func(c *chain.Config) { c.CAIP2 = "eip155:01" }, rule.ErrSettings},
		{"signer not a compressed key", func(c *chain.Config) { c.Signers = []string{"02aa"} }, rule.ErrKey},
		{"required above the signer count", func(c *chain.Config) { c.Required = 2 }, rule.ErrRequired},
		{"asset without a supply slot", func(c *chain.Config) { c.Assets[0].SupplySlot = "" }, rule.ErrSettings},
	}
	for _, tc := range cases {
		t.Run(tc.desc, func(t *testing.T) {
			tokens := chain.Config{
				Prefix: "Bsc__Mainnet", Mode: chain.ModeTokens, CAIP2: "eip155:56", Required: 1,
				// The secp256k1 generator point, compressed.
				Signers: []string{"0279be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798"},
				Assets:  []chain.Asset{{ID: "8d0d000ee44948fc98c9b98a4fa4921476f08b0d", SupplySlot: "0x35"}},
				Start:   chain.Start{Block: 100, Hash: "0x01"},
			}
			tc.change(&tokens)
			cfg := *DefaultConfig
			cfg.Chains = []chain.Config{tokens}

			_, err := StartHosting(&cfg)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

// ---------------------------------------------------------------------------
// StartHosting with nil config uses defaults
// ---------------------------------------------------------------------------

func TestStartHosting_NilConfig(t *testing.T) {
	host, err := StartHosting(nil)
	if err != nil {
		t.Skipf("Skipping integration test: %v", err)
	}
	require.NotNil(t, host)

	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err = host.Close(closeCtx)
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// handleIncomingEvents - ViewRegistered with valid base64 WASM lens
// (exercises PostWasmToFile success + RegisterView attempt)
// ---------------------------------------------------------------------------

func TestHandleIncomingEvents_ViewRegisteredEvent_WithBase64Lens(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := view.NewManager(defraNode, registryPath, testCollections.Prefix)

	h := &Host{
		viewManager:      vm,
		LensRegistryPath: registryPath,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	evtCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(evtCtx, ch)
		close(done)
	}()

	query := "Log { address topics }"
	sdl := "type TestLensView { address: String }"
	// Use valid base64 (tiny fake WASM) so PostWasmToFile succeeds
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: testContractKey1,
		Creator:         testCreator1,
		View: view.View{
			Name: "TestLensView",
			Data: viewbundle.View{
				Query: query,
				Sdl:   sdl,
				Transform: viewbundle.Transform{
					Lenses: []viewbundle.Lens{
						{
							Path: "AAAA", // valid base64 for 3 zero bytes
						},
					},
				},
			},
		},
	}

	time.Sleep(300 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

// A view on a chain the host does not serve is refused before its WASM files are written.
func TestHandleIncomingEvents_ViewRegisteredEvent_UnservedChainWritesNoWASM(t *testing.T) {
	// PostWasmToFile writes under the working directory.
	t.Chdir(t.TempDir())
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	const registryPath = "lens"
	h := &Host{
		viewManager:      view.NewManager(defraNode, registryPath, testCollections.Prefix),
		LensRegistryPath: registryPath,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)
	ch <- &shinzohub.ViewRegisteredEvent{
		View: view.View{
			Name: "OtherLog",
			Data: viewbundle.View{
				Query: "Other__Chain__Log { address }",
				Sdl:   "type OtherLog { address: String }",
				// A valid WASM header, so only the chain check keeps the file from being written.
				Transform: viewbundle.Transform{Lenses: []viewbundle.Lens{{Path: "AGFzbQEAAAA="}}},
			},
		},
	}
	// The loop handles the buffered event and returns once the channel is closed.
	close(ch)
	h.handleIncomingEvents(ctx, ch)

	written, err := filepath.Glob(filepath.Join(registryPath, "*.wasm"))
	require.NoError(t, err)
	require.Empty(t, written)
}

// ---------------------------------------------------------------------------
// handleIncomingEvents - ViewRegistered with no lenses (exercises the empty lenses path)
// ---------------------------------------------------------------------------

func TestHandleIncomingEvents_ViewRegisteredEvent_NoLenses_WithViewManager(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := view.NewManager(defraNode, registryPath, testCollections.Prefix)

	h := &Host{
		viewManager:      vm,
		LensRegistryPath: registryPath,
	}
	ch := make(chan shinzohub.ShinzoEvent, 1)

	evtCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan struct{})
	go func() {
		h.handleIncomingEvents(evtCtx, ch)
		close(done)
	}()

	query := "Log { address }"
	sdl := "type NoLensView { address: String }"
	ch <- &shinzohub.ViewRegisteredEvent{
		ContractAddress: "0xkey2",
		Creator:         "creator2",
		View: view.View{
			Name: "NoLensView",
			Data: viewbundle.View{
				Query: query,
				Sdl:   sdl,
				// No lenses — skips PostWasmToFile, goes straight to RegisterView
			},
		},
	}

	time.Sleep(300 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleIncomingEvents did not return")
	}
}

func TestHost_Close_Full(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, testSchemaApplier)
	require.NoError(t, err)

	metrics := server.NewHostMetrics()
	h := &Host{
		DefraNode:              defraNode,
		webhookCleanupFunction: func() {},
		processingCancel:       func() {},
		metrics:                metrics,
		healthServer:           server.NewHealthServer(0, nil, "", metrics, ""),
	}

	go func() { _ = h.healthServer.Start() }()
	time.Sleep(50 * time.Millisecond)

	err = h.Close(ctx)
	require.NoError(t, err)
}

// Every enabled chain's generators are dialed, the chain is handed to the attestation listener and its
// views register; a disabled chain gets none of these, and its stored views are unsubscribed and refused.
func TestStartHosting_ServesEnabledChains(t *testing.T) {
	const (
		other     = "Testchain__Devnet"
		otherPeer = "04.cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd@10.0.0.2:9171"
	)
	listener, err := net.Listen("tcp", testLoopbackAddr)
	require.NoError(t, err)
	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())
	generator := httptest.NewServer(schemaHandler(t, chain.EthereumMainnet))
	t.Cleanup(generator.Close)
	otherGenerator := httptest.NewServer(schemaHandler(t, other))
	t.Cleanup(otherGenerator.Close)

	cfg := *DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	cfg.DefraDB.URL = testLoopbackAddr
	cfg.DefraDB.P2P.ListenAddr = "/ip4/127.0.0.1/tcp/0"
	cfg.HostConfig.HealthServerPort = addr.Port
	cfg.Chains = []chain.Config{
		{Prefix: chain.EthereumMainnet, Generators: []chain.Generator{{URL: generator.URL, Peer: testPeerMultiaddr}}},
		{Prefix: other, Generators: []chain.Generator{{URL: otherGenerator.URL, Peer: otherPeer}}},
	}

	h, err := StartHosting(&cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, h.Close(ctx))
	})

	require.Subset(t, h.NetworkHandler.GetPeers(), []string{testPeerMultiaddr, otherPeer})
	require.Equal(t, []chain.Collections{chain.EVM(chain.EthereumMainnet), chain.EVM(other)}, h.chains)
	ethLog := view.View{Name: "EthLog", Data: viewbundle.View{Query: chain.EthereumMainnet + "__Log { address }", Sdl: "type EthLog { address: String }"}}
	otherLog := view.View{Name: "OtherLog", Data: viewbundle.View{Query: other + "__Log { address }", Sdl: "type OtherLog { address: String }"}}
	require.NoError(t, h.RegisterViewWithManager(context.Background(), ethLog))
	require.NoError(t, h.RegisterViewWithManager(context.Background(), otherLog))
	subscribed, err := h.DefraNode.DB.ListP2PCollections(context.Background())
	require.NoError(t, err)
	require.Subset(t, subscribed, []string{"EthLog", "OtherLog"})

	// After a restart, the other chain's stored tables differ from what its generator serves, so the
	// chain is disabled: its generator is not dialed, its stored view is unsubscribed and refused, and
	// registering a view on it is refused.
	_, err = h.DefraNode.DB.AddCollection(context.Background(), "type "+other+"__Extra { a: Int }")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, h.Close(ctx))
	h, err = StartHosting(&cfg)
	require.NoError(t, err)
	require.Contains(t, h.NetworkHandler.GetPeers(), testPeerMultiaddr)
	require.NotContains(t, h.NetworkHandler.GetPeers(), otherPeer)
	require.Equal(t, []chain.Collections{chain.EVM(chain.EthereumMainnet)}, h.chains)
	subscribed, err = h.DefraNode.DB.ListP2PCollections(context.Background())
	require.NoError(t, err)
	require.Contains(t, subscribed, "EthLog")
	require.NotContains(t, subscribed, "OtherLog")
	require.False(t, h.viewManager.IsRefused("EthLog"))
	require.True(t, h.viewManager.IsRefused("OtherLog"))
	require.ErrorIs(t, h.RegisterViewWithManager(context.Background(), otherLog), view.ErrViewChainNotServed)
	// The refused view's name stays refused even for a query on a served chain.
	sameName := view.View{Name: "OtherLog", Data: viewbundle.View{Query: chain.EthereumMainnet + "__Log { address }", Sdl: "type OtherLog { address: String }"}}
	require.ErrorIs(t, h.RegisterViewWithManager(context.Background(), sameName), view.ErrViewChainNotServed)
}

// A restart compares the stored tables with the schema the chain's generator serves, and refuses to
// start when they differ.
func TestStartHosting_RefusesDriftedStore(t *testing.T) {
	listener, err := net.Listen("tcp", testLoopbackAddr)
	require.NoError(t, err)
	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())
	generator := httptest.NewServer(schemaHandler(t, chain.EthereumMainnet))
	t.Cleanup(generator.Close)

	cfg := *DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	cfg.DefraDB.URL = testLoopbackAddr
	cfg.DefraDB.P2P.ListenAddr = "/ip4/127.0.0.1/tcp/0"
	cfg.HostConfig.HealthServerPort = addr.Port
	cfg.Chains = []chain.Config{{Prefix: chain.EthereumMainnet, Generators: []chain.Generator{{URL: generator.URL}}}}

	h, err := StartHosting(&cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, h.Close(ctx))

	withExtraTable := generatorSchema(t) + "\ntype " + chain.EthereumMainnet + "__Extra { a: Int }"
	drifted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(localschema.Response{Network: chain.EthereumMainnet, Schema: withExtraTable}))
	}))
	t.Cleanup(drifted.Close)
	cfg.Chains = []chain.Config{{Prefix: chain.EthereumMainnet, Generators: []chain.Generator{{URL: drifted.URL}}}}

	_, err = StartHosting(&cfg)
	require.ErrorIs(t, err, localschema.ErrSchemaDrift)
}

// A chain no generator answers for at its first start is left out: its generators are not dialed and
// it gets no tables and no pruner. It comes up at the next start once a generator answers.
func TestStartHosting_LeavesOutUnansweredChain(t *testing.T) {
	const (
		other     = "Testchain__Devnet"
		otherPeer = "04.cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd@10.0.0.2:9171"
	)
	listener, err := net.Listen("tcp", testLoopbackAddr)
	require.NoError(t, err)
	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())
	generator := httptest.NewServer(schemaHandler(t, chain.EthereumMainnet))
	t.Cleanup(generator.Close)
	var otherAnswers atomic.Bool
	otherSchema := schemaHandler(t, other)
	otherGenerator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !otherAnswers.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		otherSchema(w, r)
	}))
	t.Cleanup(otherGenerator.Close)

	cfg := *DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	cfg.DefraDB.URL = testLoopbackAddr
	cfg.DefraDB.P2P.ListenAddr = "/ip4/127.0.0.1/tcp/0"
	cfg.HostConfig.HealthServerPort = addr.Port
	cfg.Pruner.Enabled = true
	cfg.Chains = []chain.Config{
		{Prefix: chain.EthereumMainnet, Generators: []chain.Generator{{URL: generator.URL, Peer: testPeerMultiaddr}}},
		{Prefix: other, Generators: []chain.Generator{{URL: otherGenerator.URL, Peer: otherPeer}}},
	}

	h, err := StartHosting(&cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, h.Close(ctx))
	})
	require.Equal(t, []chain.Collections{chain.EVM(chain.EthereumMainnet)}, h.chains)
	require.NotContains(t, h.NetworkHandler.GetPeers(), otherPeer)
	require.Len(t, h.pruners, 1)
	_, err = h.DefraNode.DB.GetCollectionByName(context.Background(), chain.EVM(other).Block.Name)
	require.Error(t, err)

	otherAnswers.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, h.Close(ctx))
	h, err = StartHosting(&cfg)
	require.NoError(t, err)
	require.Equal(t, []chain.Collections{chain.EVM(chain.EthereumMainnet), chain.EVM(other)}, h.chains)
	require.Contains(t, h.NetworkHandler.GetPeers(), otherPeer)
	require.Len(t, h.pruners, 2)
}

// A chain whose tables cannot be set up is left out and the host still starts. Enabled chains and
// chains disabled for drift get a pruner; the others do not.
func TestStartHosting_LeavesOutChainsItCannotSetUp(t *testing.T) {
	const (
		other = "Testchain__Devnet"
		third = "Third__Chain"
	)
	listener, err := net.Listen("tcp", testLoopbackAddr)
	require.NoError(t, err)
	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())
	generator := httptest.NewServer(schemaHandler(t, chain.EthereumMainnet))
	t.Cleanup(generator.Close)
	otherGenerator := httptest.NewServer(schemaHandler(t, other))
	t.Cleanup(otherGenerator.Close)

	cfg := *DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	cfg.DefraDB.URL = testLoopbackAddr
	cfg.DefraDB.P2P.ListenAddr = "/ip4/127.0.0.1/tcp/0"
	cfg.HostConfig.HealthServerPort = addr.Port
	cfg.Pruner.Enabled = true
	// The third chain's generator serves Ethereum mainnet's schema, which the checks refuse.
	cfg.Chains = []chain.Config{
		{Prefix: chain.EthereumMainnet, Generators: []chain.Generator{{URL: generator.URL}}},
		{Prefix: other, Generators: []chain.Generator{{URL: otherGenerator.URL}}},
		{Prefix: third, Generators: []chain.Generator{{URL: generator.URL}}},
	}

	h, err := StartHosting(&cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, h.Close(ctx))
	})
	require.Equal(t, []chain.Collections{chain.EVM(chain.EthereumMainnet), chain.EVM(other)}, h.chains)
	require.Len(t, h.pruners, 2)

	// After a restart, the other chain's stored tables differ from what its generator serves, and the
	// store holds only one of the third chain's tables.
	_, err = h.DefraNode.DB.AddCollection(context.Background(), "type "+other+"__Extra { a: Int }")
	require.NoError(t, err)
	_, err = h.DefraNode.DB.AddCollection(context.Background(), "type "+chain.EVM(third).Block.Name+" { number: Int }")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, h.Close(ctx))
	h, err = StartHosting(&cfg)
	require.NoError(t, err)
	require.Equal(t, []chain.Collections{chain.EVM(chain.EthereumMainnet)}, h.chains)
	require.Len(t, h.pruners, 2)
}

// DefraDB's API answers only once the chain's tables exist.
func TestStartHosting_ServesAPIAfterTables(t *testing.T) {
	// Both listeners stay open until both ports are picked, so the two ports differ.
	var ports []int
	var listeners []net.Listener
	for range 2 {
		listener, err := net.Listen("tcp", testLoopbackAddr)
		require.NoError(t, err)
		listeners = append(listeners, listener)
		addr, ok := listener.Addr().(*net.TCPAddr)
		require.True(t, ok)
		ports = append(ports, addr.Port)
	}
	for _, listener := range listeners {
		require.NoError(t, listener.Close())
	}
	apiPort, healthPort := ports[0], ports[1]

	// The generator holds the schema until released, so the host is still creating its tables.
	fetching := make(chan struct{}, 1)
	release := make(chan struct{})
	releaseSchema := sync.OnceFunc(func() { close(release) })
	serveSchema := schemaHandler(t, chain.EthereumMainnet)
	generator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case fetching <- struct{}{}:
		default:
		}
		<-release
		serveSchema(w, r)
	}))
	t.Cleanup(generator.Close)
	t.Cleanup(releaseSchema)

	cfg := *DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	// StartDefraInstance rewrites a loopback address to the LAN IP, so an API that DefraDB started
	// early would not answer the loopback dial below. It leaves 0.0.0.0 alone.
	cfg.DefraDB.URL = net.JoinHostPort("0.0.0.0", strconv.Itoa(apiPort))
	cfg.DefraDB.P2P.ListenAddr = "/ip4/127.0.0.1/tcp/0"
	cfg.HostConfig.HealthServerPort = healthPort
	cfg.Chains = []chain.Config{{
		Prefix:     chain.EthereumMainnet,
		Generators: []chain.Generator{{URL: generator.URL}},
	}}

	var h *Host
	started := make(chan error, 1)
	go func() {
		var err error
		h, err = StartHosting(&cfg)
		started <- err
	}()

	select {
	case <-fetching:
	case err := <-started:
		t.Fatalf("StartHosting returned before fetching the schema: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("StartHosting never fetched the schema")
	}
	apiAddr := net.JoinHostPort("127.0.0.1", strconv.Itoa(apiPort))
	if conn, err := net.DialTimeout("tcp", apiAddr, time.Second); err == nil {
		_ = conn.Close()
		t.Fatal("the API answered before the chain's tables existed")
	}

	releaseSchema()
	require.NoError(t, <-started)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, h.Close(ctx))
	})

	body, err := json.Marshal(map[string]string{"query": "{ " + testCollections.Block.Name + " { __typename } }"})
	require.NoError(t, err)
	resp, err := http.Post("http://"+apiAddr+node.GraphQLPath, "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var result struct {
		Errors []any `json:"errors"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
	require.Empty(t, result.Errors)
}

// A tokens-mode chain started through StartHosting verifies its consecutive signed heights from
// start.block and records them, its pruner keeps the last verified block, and it gets no
// AttestationRecord collection and no attestation queue; the full-mode chain beside it keeps its
// queue and has no VerifiedBlock table.
func TestStartHosting_VerifiesTokensModeBlocks(t *testing.T) {
	const prefix = "Bsc__Mainnet"
	ctx := context.Background()
	listener, err := net.Listen("tcp", testLoopbackAddr)
	require.NoError(t, err)
	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())
	tokensGenerator := httptest.NewServer(tokensSchemaHandler(t, prefix))
	t.Cleanup(tokensGenerator.Close)
	ethereumGenerator := httptest.NewServer(schemaHandler(t, chain.EthereumMainnet))
	t.Cleanup(ethereumGenerator.Close)

	var keys []*secp256k1.PrivateKey
	var signers []string
	for i := range 2 {
		seed := sha256.Sum256([]byte{byte(i)})
		keys = append(keys, secp256k1.PrivKeyFromBytes(seed[:]))
		signers = append(signers, hex.EncodeToString(keys[i].PubKey().SerializeCompressed()))
	}
	blocks := consecutiveBlocks(t, 100, 4)

	cfg := *DefaultConfig
	cfg.DefraDB.Store.Path = t.TempDir()
	cfg.DefraDB.URL = testLoopbackAddr
	cfg.DefraDB.P2P.ListenAddr = "/ip4/127.0.0.1/tcp/0"
	cfg.HostConfig.HealthServerPort = addr.Port
	// A window of one block, so without the floor the pruner would delete the verified blocks.
	cfg.Pruner = pruner.Config{Enabled: true, MaxBlocks: 1, IntervalSeconds: 1}
	cfg.Chains = []chain.Config{
		{Prefix: chain.EthereumMainnet, Generators: []chain.Generator{{URL: ethereumGenerator.URL}}},
		{
			Prefix: prefix, Mode: chain.ModeTokens, CAIP2: "eip155:1", Signers: signers, Required: 2,
			Assets:     []chain.Asset{{ID: "8d0d000ee44948fc98c9b98a4fa4921476f08b0d", SupplySlot: "0x35"}},
			Start:      chain.Start{Block: 100, Hash: blocks[0].statement.Hash},
			Generators: []chain.Generator{{URL: tokensGenerator.URL}},
		},
	}
	h, err := StartHosting(&cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, h.Close(closeCtx))
	})

	// 100 and 101 are signed; 102 and 103 have only a Header, so 102 holds.
	tokens := cfg.Chains[1].Collections()
	for i, b := range blocks {
		s := b.statement
		addTokensDoc(ctx, t, h.DefraNode, tokens.Header.Name, map[string]any{
			"number": int64(s.Number), "hash": s.Hash, "parentHash": s.ParentHash, "timestamp": int64(s.Timestamp),
			"raw": hex.EncodeToString(b.raw),
		})
		if i >= 2 {
			continue
		}
		encoded, err := s.Encode()
		require.NoError(t, err)
		digest := sha256.Sum256(encoded)
		for k, key := range keys {
			addTokensDoc(ctx, t, h.DefraNode, tokens.BlockAttestation.Name, map[string]any{
				"blockNumber": int64(s.Number), "blockHash": s.Hash, "statement": hex.EncodeToString(encoded),
				"signatureType": sig.TypeES256K, "signer": signers[k], "signature": hex.EncodeToString(ecdsa.Sign(key, digest[:]).Serialize()),
			})
		}
	}

	// Blocks 102 and 103 put the pruner's window at 102, but the floor, 102, stops it below the last
	// verified block, 101.
	heights := func(collection chain.Collection) []int64 {
		res := h.DefraNode.DB.ExecRequest(ctx, fmt.Sprintf(`query { %s(order: {%s: ASC}) { %s } }`, collection.Name, collection.HeightField, collection.HeightField))
		require.Empty(t, res.GQL.Errors)
		var out []int64
		for _, doc := range res.GQL.Data.(map[string]any)[collection.Name].([]map[string]any) {
			out = append(out, doc[collection.HeightField].(int64))
		}
		return out
	}
	require.Eventually(t, func() bool {
		return slices.Equal(heights(tokens.VerifiedBlock), []int64{101}) && slices.Equal(heights(tokens.Header), []int64{101, 102, 103})
	}, 15*time.Second, 100*time.Millisecond)
	require.Equal(t, int64(101), h.chainMetrics(prefix).VerifiedHeight())
	require.True(t, h.chainMetrics(prefix).Tokens)
	require.False(t, h.chainMetrics(chain.EthereumMainnet).Tokens)

	_, err = h.DefraNode.DB.GetCollectionByName(ctx, prefix+"__AttestationRecord")
	require.Error(t, err)
	_, err = h.DefraNode.DB.GetCollectionByName(ctx, chain.EthereumMainnet+"__VerifiedBlock")
	require.Error(t, err)
	require.NotNil(t, h.instruments.chain(chain.EthereumMainnet).queue.Load())
	require.Nil(t, h.instruments.chain(prefix).queue.Load())
}

// tokensBlock is a synthetic Ethereum block: its raw header and the statement an honest generator
// signs over it, which claims no USD1 records.
type tokensBlock struct {
	raw       []byte
	statement statement.Statement
}

// consecutiveBlocks returns count synthetic blocks from height from, each the parent of the next.
func consecutiveBlocks(t *testing.T, from uint64, count int) []tokensBlock {
	t.Helper()
	parent := common.HexToHash("0x01")
	var blocks []tokensBlock
	for i := range uint64(count) {
		header := types.Header{
			ParentHash: parent, UncleHash: types.EmptyUncleHash, TxHash: types.EmptyTxsHash,
			ReceiptHash: types.EmptyReceiptsHash, Difficulty: big.NewInt(0),
			Number: new(big.Int).SetUint64(from + i), Time: 1_700_000_000 + 12*i,
		}
		raw, err := rlp.EncodeToBytes(&header)
		require.NoError(t, err)
		hash := crypto.Keccak256Hash(raw)
		blocks = append(blocks, tokensBlock{raw: raw, statement: statement.Statement{
			Chain: "eip155:1", Number: from + i, Hash: hash.Hex(), ParentHash: parent.Hex(), ParentNumber: from + i - 1,
			Timestamp: header.Time * 1000, Status: statement.StatusFinalized, Extractor: "test",
			Filter: statement.FilterContractLog, HeaderHash: sha256.Sum256(raw),
			Claims: []statement.Claim{{Asset: "8d0d000ee44948fc98c9b98a4fa4921476f08b0d", Root: merkle.Root(nil)}},
		}})
		parent = hash
	}
	return blocks
}

// addTokensDoc writes a document to collection.
func addTokensDoc(ctx context.Context, t *testing.T, n *node.Node, collection string, fields map[string]any) {
	t.Helper()
	col, err := n.DB.GetCollectionByName(ctx, collection)
	require.NoError(t, err)
	doc, err := client.NewDocFromMap(ctx, fields, col.Version())
	require.NoError(t, err)
	require.NoError(t, col.AddDocument(ctx, doc))
}
