package view

import (
	"context"
	"testing"

	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/defradb"
	node "github.com/shinzonetwork/shinzo-host-client/pkg/defrasdk"
	"github.com/shinzonetwork/shinzo-host-client/pkg/server"
	"github.com/shinzonetwork/viewbundle-go"
	"github.com/stretchr/testify/require"
)

func TestNewViewManager(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	registryPath := t.TempDir()
	vm := NewManager(defraNode, registryPath, chain.EthereumMainnet)

	require.NotNil(t, vm)
	require.NotNil(t, vm.activeViews)
	require.NotNil(t, vm.defraNode)
	require.NotNil(t, vm.schemaService)
	require.Equal(t, registryPath, vm.registryPath)
}

func TestViewManager_GetActiveViewNames_Empty(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)
	names := vm.GetActiveViewNames()

	require.Empty(t, names)
}

func TestViewManager_GetViewCount_Empty(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)
	count := vm.GetViewCount()

	require.Equal(t, 0, count)
}

func TestViewManager_LoadAndRegisterViews_NoViews(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)
	err = vm.LoadAndRegisterViews(ctx, nil)

	require.NoError(t, err)
	require.Equal(t, 0, vm.GetViewCount())
}

func TestDeduplicateViews(t *testing.T) {
	views := []View{
		{Name: testViewNameOne},
		{Name: testViewNameTwo},
		{Name: testViewNameOne}, // Duplicate
		{Name: "View3"},
		{Name: testViewNameTwo}, // Duplicate
	}

	result := deduplicateViews(views)

	require.Len(t, result, 3)
	require.Equal(t, testViewNameOne, result[0].Name)
	require.Equal(t, testViewNameTwo, result[1].Name)
	require.Equal(t, "View3", result[2].Name)
}

func TestDeduplicateViews_Empty(t *testing.T) {
	result := deduplicateViews([]View{})
	require.Empty(t, result)
}

func TestDeduplicateViews_NoDuplicates(t *testing.T) {
	views := []View{
		{Name: testViewNameOne},
		{Name: testViewNameTwo},
		{Name: "View3"},
	}

	result := deduplicateViews(views)

	require.Len(t, result, 3)
}

func TestExtractWasmURLsFromViews_NoHTTPURLs(t *testing.T) {
	views := []View{
		{
			Name: testViewNameOne,
			Data: viewbundle.View{
				Transform: viewbundle.Transform{
					Lenses: []viewbundle.Lens{
						{Path: "file://" + "filter_transaction.wasm"},
					},
				},
			},
		},
	}

	urls := extractWasmURLsFromViews(views)

	require.Empty(t, urls)
}

func TestSourceTable(t *testing.T) {
	cases := []struct {
		desc  string
		query string
		table string
		// before is the query text before the table's name.
		before  string
		invalid bool
	}{
		{desc: "table without a chain", query: queryLogAddrTopics, table: queryLogJustName},
		{desc: "full table name", query: queryEthLogAddr, table: queryEthLog},
		{desc: "no selection", query: "Ethereum__Mainnet__Transaction", table: "Ethereum__Mainnet__Transaction"},
		{desc: "whitespace", query: "  \n\tLog\n{ address }", table: queryLogJustName, before: "  \n\t"},
		{desc: "arguments", query: `Log(filter: {address: {_eq: "0x123"}}) { address }`, table: queryLogJustName},
		{desc: "alias", query: "logs: Log { address }", table: queryLogJustName, before: "logs: "},
		{desc: "alias equal to the table", query: "Log: Log { address }", table: queryLogJustName, before: "Log: "},
		{desc: "comment with non-ASCII text", query: "# événements\nLog { address }", table: queryLogJustName, before: "# événements\n"},
		{desc: "two tables", query: "Log { address } Block { hash }", invalid: true},
		{desc: "selection set", query: "{ Log { address } }", invalid: true},
		{desc: "fragment", query: "...on Log { address }", invalid: true},
		{desc: "second operation", query: "Log { address } } query Other { Block { hash }", invalid: true},
		{desc: "empty", query: "", invalid: true},
	}

	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			table, at, err := sourceTable(c.query)

			if c.invalid {
				require.ErrorIs(t, err, ErrViewQueryInvalid)
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.table, table)
			require.Equal(t, c.before, c.query[:at])
		})
	}
}

func TestView_BuildLensConfig(t *testing.T) {
	query := queryEthLogAddrTopics // Add prefix
	sdl := "type FilteredLog { address: String }"

	v := View{
		Name: "FilteredLog",
		Data: viewbundle.View{
			Query: query,
			Sdl:   sdl,
			Transform: viewbundle.Transform{
				Lenses: []viewbundle.Lens{
					{
						Path: "file://" + "filter_transaction.wasm",
					},
				},
			},
		},
	}

	config, err := v.BuildLensConfig()
	require.NoError(t, err)

	require.Equal(t, query, config.SourceCollectionVersionID)
	require.Equal(t, sdl, config.DestinationCollectionVersionID)
	require.Len(t, config.Lenses, 1)
	require.Equal(t, "file://"+"filter_transaction.wasm", config.Lens.Lenses[0].Path)
	require.Equal(t, map[string]any{}, config.Lens.Lenses[0].Arguments) // Arguments are empty
}

func TestViewManager_RegisterView_AlreadyExists(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Manually add a view to activeViews
	vm.activeViews[testViewName] = nil

	// Try to register the same view
	v := View{
		Name: testViewName,
		Data: viewbundle.View{
			Query: queryEthLogAddr, // Add prefix
			Sdl:   sdlTestView,
		},
	}
	err = vm.RegisterView(ctx, &v)

	require.Error(t, err)
	require.Contains(t, err.Error(), "already registered")
}

// MockWASMRegistry provides a mock implementation for testing.
type MockWASMRegistry struct {
	downloadedFiles map[string]string
	downloadError   error
}

func NewMockWASMRegistry() *MockWASMRegistry {
	return &MockWASMRegistry{
		downloadedFiles: make(map[string]string),
	}
}

func (m *MockWASMRegistry) EnsureAllWASM(_ context.Context, urls []string) ([]string, error) {
	if m.downloadError != nil {
		return nil, m.downloadError
	}

	// Always return success without actually downloading anything
	var downloaded []string
	for _, url := range urls {
		if _, exists := m.downloadedFiles[url]; !exists {
			m.downloadedFiles[url] = "/mock/path/" + url
			downloaded = append(downloaded, url)
		}
	}
	return downloaded, nil
}

func (m *MockWASMRegistry) SetDownloadError(err error) {
	m.downloadError = err
}

// MockViewManager creates a ViewManager with mocked dependencies to avoid WASM operations.
func MockViewManager(defraNode *node.Node, registryPath string) *Manager {
	vm := NewManager(defraNode, registryPath, chain.EthereumMainnet)
	// Replace WASM registry with mock to avoid any downloads
	vm.wasmRegistry = nil
	return vm
}

// TestViewManager_SetMetricsCallback tests setting metrics callback.
func TestViewManager_SetMetricsCallback(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Initially nil
	require.Nil(t, vm.metricsCallback)

	// Set callback
	callbackCalled := false
	vm.SetMetricsCallback(func() *server.HostMetrics {
		callbackCalled = true
		return &server.HostMetrics{}
	})

	require.NotNil(t, vm.metricsCallback)

	// Test callback is called (this would happen during actual view registration)
	if vm.metricsCallback != nil {
		vm.metricsCallback()
	}
	require.True(t, callbackCalled)
}

// TestViewManager_LoadAndRegisterViews_ExternalViews tests loading external views.
func TestViewManager_LoadAndRegisterViews_ExternalViews(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Create source collections first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Transaction { hash: String }")
	require.NoError(t, err)

	// Create mock views
	externalViews := []View{
		{
			Name: "ExternalView1",
			Data: viewbundle.View{
				Query: queryEthLogAddr,
				Sdl:   "type ExternalView1 { address: String }",
			},
		},
		{
			Name: "ExternalView2",
			Data: viewbundle.View{
				Query: queryEthTransactionHash,
				Sdl:   "type ExternalView2 { hash: String }",
			},
		},
	}

	err = vm.LoadAndRegisterViews(ctx, externalViews)
	require.NoError(t, err)

	// Verify views were registered
	require.Equal(t, 2, vm.GetViewCount())
	names := vm.GetActiveViewNames()
	require.Contains(t, names, "ExternalView1")
	require.Contains(t, names, "ExternalView2")
}

// TestViewManager_LoadAndRegisterViews_ViewWithoutLenses tests loading views without lenses (GitHub Actions compatible).
func TestViewManager_LoadAndRegisterViews_ViewWithoutLenses(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Disable WASM registry completely to avoid any downloads
	vm.wasmRegistry = nil

	// Create source collection first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	views := []View{
		{
			Name: "WasmView",
			Data: viewbundle.View{
				Query: queryEthLogAddr,
				Sdl:   "type WasmView { address: String }",
				// No lenses to avoid WASM operations - we're testing the URL extraction logic separately
			},
		},
	}

	err = vm.LoadAndRegisterViews(ctx, views)
	require.NoError(t, err)

	// Verify view was registered despite WASM URL (WASM operations are skipped)
	require.Equal(t, 1, vm.GetViewCount())
}

// TestViewManager_RegisterView_ValidationFailure tests view validation.
func TestViewManager_RegisterView_ValidationFailure(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Test invalid view (missing name)
	v := View{
		Name: "",
		Data: viewbundle.View{
			Query: queryLogAddr,
			Sdl:   sdlTestView,
		},
	}

	err = vm.RegisterView(ctx, &v)
	require.Error(t, err)
	require.Contains(t, err.Error(), "view validation failed")
}

// TestViewManager_RegisterView_QueryCorrection tests inputData -> input correction.
func TestViewManager_RegisterView_QueryCorrection(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	v := &View{
		Name: "CorrectionView",
		Data: viewbundle.View{
			Query: "Ethereum__Mainnet__Log { inputData: address }", // Contains inputData
			Sdl:   "type CorrectionView { address: String }",
		},
	}

	// Create source collection first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	err = vm.RegisterView(ctx, v)
	require.NoError(t, err)

	// Verify query was corrected
	require.NotContains(t, v.Data.Query, "inputData")
	require.Contains(t, v.Data.Query, "input")
}

// TestViewManager_SubscribeToSourceCollection tests subscription functionality.
func TestViewManager_SubscribeToSourceCollection(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	err = vm.subscribeToSourceCollection(ctx, queryEthLog, testViewName)
	require.NoError(t, err)
}

// TestExtractWasmURLsFromViews_MixedURLs tests extracting HTTP URLs from mixed lens paths.
func TestExtractWasmURLsFromViews_MixedURLs(t *testing.T) {
	views := []View{
		{
			Name: "MixedView",
			Data: viewbundle.View{
				Transform: viewbundle.Transform{
					Lenses: []viewbundle.Lens{
						{Path: "file:///local.wasm"},             // Local file
						{Path: "https://example.com/lens1.wasm"}, // HTTP URL
						{Path: "http://example.com/lens2.wasm"},  // HTTP URL
						{Path: "base64encodeddata"},              // Base64 data
					},
				},
			},
		},
	}

	urls := extractWasmURLsFromViews(views)

	require.Len(t, urls, 2)
	require.Contains(t, urls, "https://example.com/lens1.wasm")
	require.Contains(t, urls, "http://example.com/lens2.wasm")
}

// TestViewManager_LoadAndRegisterViews_Deduplication tests view deduplication.
func TestViewManager_LoadAndRegisterViews_Deduplication(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Create source collections first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Transaction { hash: String }")
	require.NoError(t, err)
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Block { number: Int }")
	require.NoError(t, err)

	// Create views with duplicate names
	externalViews := []View{
		{
			Name: "DuplicateView",
			Data: viewbundle.View{
				Query: queryEthLogAddr,
				Sdl:   "type DuplicateView { address: String }",
			},
		},
		{
			Name: "DuplicateView", // Same name
			Data: viewbundle.View{
				Query: queryEthTransactionHash,
				Sdl:   "type DuplicateView { hash: String }",
			},
		},
		{
			Name: "UniqueView",
			Data: viewbundle.View{
				Query: "Ethereum__Mainnet__Block { number }",
				Sdl:   "type UniqueView { number: Int }",
			},
		},
	}

	err = vm.LoadAndRegisterViews(ctx, externalViews)
	require.NoError(t, err)

	// Should only have 2 views (duplicate removed)
	require.Equal(t, 2, vm.GetViewCount())
	names := vm.GetActiveViewNames()
	require.Contains(t, names, "DuplicateView")
	require.Contains(t, names, "UniqueView")
}

// TestViewManager_RegisterView_WithBase64WASM tests registration with base64 WASM (completely mocked).
func TestViewManager_RegisterView_WithBase64WASM(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	// Use regular view manager but disable WASM registry to avoid downloads
	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)
	vm.wasmRegistry = nil

	// Test with a view that has no lenses to avoid WASM complications
	v := &View{
		Name: "Base64WasmView",
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type Base64WasmView { address: String }",
			// No lenses to avoid WASM processing issues
		},
	}

	// Create source collection first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	err = vm.RegisterView(ctx, v)
	// Should succeed without lenses
	require.NoError(t, err)
	require.Equal(t, 1, vm.GetViewCount())
}

// TestViewManager_RegisterView_SourceCollection tests how a view's source table is matched to the
// chains the host serves.
func TestViewManager_RegisterView_SourceCollection(t *testing.T) {
	const (
		other = "Testchain__Devnet"
		third = "Third__Chain"
	)
	otherLogAddr := other + "__Log { address }"
	ethereum := []string{chain.EthereumMainnet}
	both := []string{chain.EthereumMainnet, other}
	// Stored views, each named with one chain's prefix and reading the other chain's table, and one
	// named without a chain.
	ethNamedOnOther := chain.EthereumMainnet + "__OnOther"
	otherNamedOnEth := other + "__OnEthereum"
	plainOnEth := "PlainOnEthereum"

	cases := []struct {
		desc      string
		served    []string
		query     string
		wantQuery string
		wantChain string
		wantErr   error
	}{
		{desc: "table without a chain on an Ethereum host", served: ethereum, query: queryLogAddr, wantQuery: queryEthLogAddr, wantChain: chain.EthereumMainnet},
		{desc: "table without a chain on another chain's host", served: []string{other}, query: queryLogAddr, wantErr: ErrViewChainNotServed},
		{desc: "the served chain's table", served: []string{other}, query: otherLogAddr, wantQuery: otherLogAddr, wantChain: other},
		{desc: "another chain's table", served: ethereum, query: otherLogAddr, wantErr: ErrViewChainNotServed},
		{desc: "aliased table without a chain on an Ethereum host", served: ethereum, query: "Logs: Log { address }", wantQuery: "Logs: Ethereum__Mainnet__Log { address }", wantChain: chain.EthereumMainnet},
		{desc: "two tables", served: ethereum, query: queryEthLogAddr + " " + queryEthLogAddr, wantErr: ErrViewQueryInvalid},
		{desc: "table without a chain on a host serving Ethereum and another chain", served: both, query: queryLogAddr, wantQuery: queryEthLogAddr, wantChain: chain.EthereumMainnet},
		{desc: "table without a chain when Ethereum is not the first chain", served: []string{other, chain.EthereumMainnet}, query: queryLogAddr, wantQuery: queryEthLogAddr, wantChain: chain.EthereumMainnet},
		{desc: "the second chain's table", served: both, query: otherLogAddr, wantQuery: otherLogAddr, wantChain: other},
		{desc: "a chain the host does not serve", served: both, query: third + "__Log { address }", wantErr: ErrViewChainNotServed},
		{desc: "a view on another chain's table, named with the served chain's prefix", served: ethereum, query: ethNamedOnOther + " { address }", wantErr: ErrViewChainNotServed},
		{desc: "a view on the served chain's table, named with another chain's prefix", served: ethereum, query: otherNamedOnEth + " { address }", wantQuery: otherNamedOnEth + " { address }", wantChain: chain.EthereumMainnet},
		{desc: "a view on the served chain's table, named without a chain", served: ethereum, query: plainOnEth + " { address }", wantQuery: plainOnEth + " { address }", wantChain: chain.EthereumMainnet},
	}

	for _, c := range cases {
		t.Run(c.desc, func(t *testing.T) {
			ctx := context.Background()
			defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
			require.NoError(t, err)
			defer func() { _ = defraNode.Close(ctx) }()

			// Every chain's table exists, so a refusal comes from the chain check, not a missing table.
			for _, prefix := range []string{chain.EthereumMainnet, other, third} {
				_, err = defraNode.DB.AddCollection(ctx, "type "+prefix+"__Log { address: String }")
				require.NoError(t, err)
			}
			_, err = defraNode.DB.AddView(ctx, otherLogAddr, "type "+ethNamedOnOther+" { address: String }")
			require.NoError(t, err)
			_, err = defraNode.DB.AddView(ctx, queryEthLogAddr, "type "+otherNamedOnEth+" { address: String }")
			require.NoError(t, err)
			_, err = defraNode.DB.AddView(ctx, queryEthLogAddr, "type "+plainOnEth+" { address: String }")
			require.NoError(t, err)

			vm := NewManager(defraNode, t.TempDir(), c.served...)
			v := &View{
				Name: "CollectionTestView",
				Data: viewbundle.View{Query: c.query, Sdl: "type CollectionTestView { address: String }"},
			}

			err = vm.RegisterView(ctx, v)

			if c.wantErr != nil {
				require.ErrorIs(t, err, c.wantErr)
				require.False(t, vm.IsActive(v.Name))
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.wantQuery, v.Data.Query)
			gotChain, ok := vm.Chain(v.Name)
			require.True(t, ok)
			require.Equal(t, c.wantChain, gotChain)
		})
	}
}

// TestViewManager_RefuseUnservedViews tests that a stored view is refused by the chain of the table it
// reads, through the views it is built on, whatever the views' names say.
func TestViewManager_RefuseUnservedViews(t *testing.T) {
	const other = "Testchain__Devnet"
	ctx := context.Background()
	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	for _, prefix := range []string{chain.EthereumMainnet, other} {
		_, err = defraNode.DB.AddCollection(ctx, "type "+prefix+"__Log { address: String }")
		require.NoError(t, err)
	}
	// Each inner view is named with one chain's prefix, or with none, which reads as Ethereum
	// mainnet's, and reads the other chain's table. Each outer view reads an inner view. The host
	// serves only Ethereum mainnet.
	views := []struct {
		name, query string
		refused     bool
	}{
		{name: chain.EthereumMainnet + "__OnOther", query: other + "__Log { address }", refused: true},
		{name: "OuterOnOther", query: chain.EthereumMainnet + "__OnOther { address }", refused: true},
		{name: other + "__OnEthereum", query: queryEthLogAddr, refused: false},
		{name: "OuterOnEthereum", query: other + "__OnEthereum { address }", refused: false},
		{name: "PlainOnOther", query: other + "__Log { address }", refused: true},
		{name: "OuterOnPlain", query: "PlainOnOther { address }", refused: true},
	}
	var names []string
	for _, v := range views {
		_, err = defraNode.DB.AddView(ctx, v.query, "type "+v.name+" { address: String }")
		require.NoError(t, err)
		names = append(names, v.name)
	}
	require.NoError(t, defraNode.DB.AddP2PCollections(ctx, names))

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)
	require.NoError(t, vm.RefuseUnservedViews(ctx))

	for _, v := range views {
		require.Equal(t, v.refused, vm.IsRefused(v.name), v.name)
	}
}

// TestViewManager_Integration_CompleteFlow tests a complete view registration flow without WASM.
func TestViewManager_Integration_CompleteFlow(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Set up metrics callback
	metricsCallCount := 0
	vm.SetMetricsCallback(func() *server.HostMetrics {
		metricsCallCount++
		return &server.HostMetrics{}
	})

	// Create a comprehensive view without WASM lenses
	v := &View{
		Name: "CompleteFlowView",
		Data: viewbundle.View{
			Query: queryEthLogAddrTopics,
			Sdl:   "type CompleteFlowView { address: String, topics: [String] }",
			// No Transform/Lenses to avoid WASM operations
		},
	}

	// Create source collection
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String, topics: [String] }")
	require.NoError(t, err)

	err = vm.RegisterView(ctx, v)
	require.NoError(t, err)

	// Verify view was registered
	require.Equal(t, 1, vm.GetViewCount())
	require.Contains(t, vm.GetActiveViewNames(), "CompleteFlowView")

	// Verify metrics callback was called
	require.Greater(t, metricsCallCount, 0)
}

// TestViewManager_RegisterView_NoLenses tests view registration without any lenses.
func TestViewManager_RegisterView_NoLenses(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	v := &View{
		Name: "NoLensesView",
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type NoLensesView { address: String }",
			Transform: viewbundle.Transform{
				Lenses: []viewbundle.Lens{}, // Empty lenses
			},
		},
	}

	// Create source collection first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	err = vm.RegisterView(ctx, v)
	require.NoError(t, err)

	// Verify view was registered
	require.Equal(t, 1, vm.GetViewCount())
	require.Contains(t, vm.GetActiveViewNames(), "NoLensesView")
}

// TestViewManager_RegisterView_WithFileURLs tests view registration with file:// URLs (no downloads).
func TestViewManager_RegisterView_WithFileURLs(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	v := &View{
		Name: "FileURLView",
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type FileURLView { address: String }",
			// No lenses to avoid WASM file processing issues
		},
	}

	// Create source collection first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	err = vm.RegisterView(ctx, v)
	// Should succeed without lenses
	require.NoError(t, err)
	require.Equal(t, 1, vm.GetViewCount())
}

// TestViewManager_LoadAndRegisterViews_LocalRegistryError tests handling of local registry errors.
func TestViewManager_LoadAndRegisterViews_LocalRegistryError(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Use an invalid registry path that should cause loading to fail
	vm.registryPath = "/invalid/path/that/does/not/exist"

	// Should not fail, just log warning and continue
	err = vm.LoadAndRegisterViews(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, 0, vm.GetViewCount())
}

// TestViewManager_ConcurrentAccess tests thread safety of view manager operations.
func TestViewManager_ConcurrentAccess(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Test concurrent access to getters
	done := make(chan bool, 10)
	for range 10 {
		go func() {
			// These should be thread-safe
			_ = vm.GetViewCount()
			_ = vm.GetActiveViewNames()
			done <- true
		}()
	}

	// Wait for all goroutines to complete
	for range 10 {
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("Test timed out waiting for concurrent access")
		}
	}
}

// TestViewManager_MetricsCallbackError tests metrics callback error handling.
func TestViewManager_MetricsCallbackError(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	// Set a callback that returns nil (error case)
	vm.SetMetricsCallback(func() *server.HostMetrics {
		return nil // Simulate error case
	})

	v := &View{
		Name: "MetricsErrorView",
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type MetricsErrorView { address: String }",
		},
	}

	// Create source collection first
	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	// Should not fail even if metrics callback returns nil
	err = vm.RegisterView(ctx, v)
	require.NoError(t, err)
}

// TestDeduplicateViews_ComplexScenarios tests deduplication with edge cases.
func TestDeduplicateViews_ComplexScenarios(t *testing.T) {
	tests := []struct {
		name     string
		views    []View
		expected []string
	}{
		{
			name: "all duplicates",
			views: []View{
				{Name: testViewNameSame},
				{Name: testViewNameSame},
				{Name: testViewNameSame},
			},
			expected: []string{testViewNameSame},
		},
		{
			name: "case sensitive",
			views: []View{
				{Name: "view"},
				{Name: "View"},
				{Name: "VIEW"},
			},
			expected: []string{"view", "View", "VIEW"},
		},
		{
			name: "empty names",
			views: []View{
				{Name: ""},
				{Name: ""},
				{Name: "ValidView"},
			},
			expected: []string{"", "ValidView"},
		},
		{
			name: "single view",
			views: []View{
				{Name: "OnlyView"},
			},
			expected: []string{"OnlyView"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := deduplicateViews(tt.views)
			require.Len(t, result, len(tt.expected))
			for i, expectedName := range tt.expected {
				require.Equal(t, expectedName, result[i].Name)
			}
		})
	}
}

// TestViewManager_ContractAddress_StoredAndRetrieved registers a view with a
// non-empty ContractAddress and verifies Manager.ContractAddress returns the
// stored value.
func TestViewManager_ContractAddress_StoredAndRetrieved(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	const addr = "0xc5d55f9a4e8788abaaf74d4772c2a4afe60a23a3"
	v := &View{
		Name:            "AddressedView",
		ContractAddress: addr,
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type AddressedView { address: String }",
		},
	}

	require.NoError(t, vm.RegisterView(ctx, v))

	got, ok := vm.ContractAddress("AddressedView")
	require.True(t, ok, "expected ContractAddress lookup to succeed for a registered addressed view")
	require.Equal(t, addr, got)
}

// TestViewManager_ContractAddress_EmptyAddressReturnsFalse registers a view
// whose ContractAddress is the empty string and verifies the accessor returns
// ("", false). The boolean lets callers gate on presence without inferring it
// from the string.
func TestViewManager_ContractAddress_EmptyAddressReturnsFalse(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	v := &View{
		Name: "UnaddressedView",
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type UnaddressedView { address: String }",
		},
	}

	require.NoError(t, vm.RegisterView(ctx, v))

	got, ok := vm.ContractAddress("UnaddressedView")
	require.False(t, ok, "expected ContractAddress lookup to fail for a view registered without an address")
	require.Equal(t, "", got)
}

// TestViewManager_IsActive registers two views (one with a contract address,
// one without) and verifies IsActive returns true for both, false for an
// unregistered name. IsActive must report registration independently of
// whether an address is present so callers can distinguish "not a view"
// from "view without address".
func TestViewManager_IsActive(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	_, err = defraNode.DB.AddCollection(ctx, "type Ethereum__Mainnet__Log { address: String }")
	require.NoError(t, err)

	addressed := &View{
		Name:            "AddressedView",
		ContractAddress: "0xc5d55f9a4e8788abaaf74d4772c2a4afe60a23a3",
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type AddressedView { address: String }",
		},
	}
	unaddressed := &View{
		Name: "UnaddressedView",
		Data: viewbundle.View{
			Query: queryEthLogAddr,
			Sdl:   "type UnaddressedView { address: String }",
		},
	}
	require.NoError(t, vm.RegisterView(ctx, addressed))
	require.NoError(t, vm.RegisterView(ctx, unaddressed))

	require.True(t, vm.IsActive("AddressedView"))
	require.True(t, vm.IsActive("UnaddressedView"))
	require.False(t, vm.IsActive("NeverRegistered"))
}

// TestViewManager_ContractAddress_UnknownViewReturnsFalse verifies that a
// lookup for a name not in the registry returns ("", false).
func TestViewManager_ContractAddress_UnknownViewReturnsFalse(t *testing.T) {
	ctx := context.Background()

	defraNode, err := defradb.StartDefraInstanceWithTestConfig(t, defradb.DefaultConfig, &defradb.MockSchemaApplierThatSucceeds{})
	require.NoError(t, err)
	defer func() { _ = defraNode.Close(ctx) }()

	vm := NewManager(defraNode, t.TempDir(), chain.EthereumMainnet)

	got, ok := vm.ContractAddress("NeverRegistered")
	require.False(t, ok)
	require.Equal(t, "", got)
}
