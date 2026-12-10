package host

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shinzonetwork/shinzo-evidence-codec/rule"
	"github.com/shinzonetwork/shinzo-host-client/config"
	"github.com/shinzonetwork/shinzo-host-client/pkg/accounting"
	"github.com/shinzonetwork/shinzo-host-client/pkg/acp"
	"github.com/shinzonetwork/shinzo-host-client/pkg/attestation"
	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/defradb"
	"github.com/shinzonetwork/shinzo-host-client/pkg/logger"
	playgroundserver "github.com/shinzonetwork/shinzo-host-client/pkg/playground"
	"github.com/shinzonetwork/shinzo-host-client/pkg/pruner"
	"github.com/shinzonetwork/shinzo-host-client/pkg/schema"
	"github.com/shinzonetwork/shinzo-host-client/pkg/server"
	"github.com/shinzonetwork/shinzo-host-client/pkg/shinzohub"
	"github.com/shinzonetwork/shinzo-host-client/pkg/signer"
	"github.com/shinzonetwork/shinzo-host-client/pkg/verifier"
	"github.com/shinzonetwork/shinzo-host-client/pkg/view"
	"github.com/sourcenetwork/corelog"
	"github.com/sourcenetwork/defradb/client"
	"github.com/sourcenetwork/defradb/client/options"
	"github.com/sourcenetwork/defradb/event"
	defradbHttp "github.com/sourcenetwork/defradb/http"
	"github.com/sourcenetwork/defradb/node"
)

// parseTimeoutOrDefault parses a duration string or returns a default value.
func parseTimeoutOrDefault(timeoutStr string, defaultDuration time.Duration) time.Duration {
	if timeoutStr == "" {
		return defaultDuration
	}

	duration, err := time.ParseDuration(timeoutStr)
	if err != nil {
		logger.Sugar.Warnf("Invalid timeout format '%s', using default %v", timeoutStr, defaultDuration)
		return defaultDuration
	}

	return duration
}

// maxInt returns the maximum of two integers.
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

const (
	// shinzoHubRPCPort is the CometBFT RPC port ShinzoHub listens on.
	shinzoHubRPCPort = "26657"
	// shinzoHubLCDPort is the Cosmos LCD (REST) port ShinzoHub listens on.
	shinzoHubLCDPort = "1317"
)

// shinzoHubURLs holds the URLs derived from a ShinzoHub hostname for each protocol
// the host talks to it over.
type shinzoHubURLs struct {
	rpc string
	ws  string
	lcd string
}

// deriveShinzoHubURLs builds the RPC, WebSocket, and LCD (REST) URLs from a bare
// ShinzoHub hostname (config.Shinzo.HubBaseURL — no scheme, no port). Returns the
// zero value if hostname is empty.
func deriveShinzoHubURLs(hostname string) shinzoHubURLs {
	if hostname == "" {
		return shinzoHubURLs{}
	}
	return shinzoHubURLs{
		rpc: "http://" + hostname + ":" + shinzoHubRPCPort,
		ws:  "ws://" + hostname + ":" + shinzoHubRPCPort + "/websocket",
		lcd: "http://" + hostname + ":" + shinzoHubLCDPort,
	}
}

// defraProbeAddress returns the address the health check probes. The configured address
// is rewritten before the API binds, so the bound address takes precedence.
func defraProbeAddress(defraNode *node.Node, configured string) string {
	if defraNode != nil && defraNode.APIURL != "" {
		return defraNode.APIURL
	}
	return configured
}

// DefaultConfig provides a template for host configuration with sensible defaults.
var DefaultConfig *config.Config = func() *config.Config { //nolint:gochecknoglobals
	cfg := &config.Config{
		DefraDB: config.DefraDBConfig{
			URL:           defaultDefraURL,
			KeyringSecret: "test-keyring-secret-for-testing",
			P2P: config.DefraDBP2PConfig{
				Enabled:             true,
				BootstrapPeers:      []string{},
				ListenAddr:          "/ip4/0.0.0.0/tcp/9171",
				MaxRetries:          defaultMaxP2PRetries,
				RetryBaseDelayMs:    defaultRetryBaseDelayMs,
				ReconnectIntervalMs: defaultReconnectIntervalMs,
				EnableAutoReconnect: true,

				ResourceMemoryMiB:       defradb.DefaultResourceMemoryMiB,
				ResourceFileDescriptors: defradb.DefaultResourceFileDescriptors,
				MaxStreamsPerPeer:       defradb.DefaultMaxStreamsPerPeer,
			},
			Store: config.DefraDBStoreConfig{
				Path: "/tmp/defra-test-default",
			},
		},
		Shinzo: config.ShinzoConfig{
			MinimumAttestations: 1,
		},
		Schema: config.SchemaConfig{
			IndexerSchemaEndpoint: config.DefaultIndexerSchemaEndpoint,
			HTTPClientTimeoutSecs: config.DefaultSchemaHTTPClientTimeout,
		},
		Logger: config.LoggerConfig{
			Development: true,
		},
		HostConfig: config.HostConfig{
			LensRegistryPath: "./.defra/lens",
		},
		Chains: []chain.Config{{Prefix: chain.EthereumMainnet}},
	}
	return cfg
}()

// Host represents the main application state and components of the Shinzo host. It manages the DefraDB node, P2P network, view manager, health server, and other core functionalities of the host application.
type Host struct {
	DefraNode      *node.Node
	NetworkHandler *defradb.NetworkHandler // P2P network control
	chains         []chain.Collections     // The enabled chains; the attestation listener attests their block signatures

	// signature verifier as a service
	blockSignatureVerifier *attestation.BlockSignatureVerifier // Block signature verifier for block-signed documents
	blockCIDCollector      *attestation.BlockCIDCollector      // Collects CIDs per block for batch verification

	webhookCleanupFunction func()
	LensRegistryPath       string
	processingCancel       context.CancelFunc   // For canceling the event processing goroutine
	listenerDone           <-chan struct{}      // Closed once the attestation listener has stopped
	playgroundServer       *http.Server         // Playground HTTP server (if enabled)
	apiServer              *defradbHttp.Server  // Serves DefraDB's API, wrapped in the ACP middleware when it is enabled
	apiHandler             *defradbHttp.Handler // DefraDB's API handler that apiServer serves
	acpMiddleware          *acp.Middleware      // Billing gate; drained on Close so in-flight records are not lost
	config                 *config.Config       // Host configuration including StartHeight

	// VIEW MANAGEMENT SYSTEM: Handle lens transformations and view lifecycle
	viewManager *view.Manager // Manages view lifecycle and processing

	// Indexers seen attesting on each enabled chain, by prefix, snapshotted into service records for
	// the chain a billed view reads. Nil when recording is off.
	attesters map[string]*observedAttesters

	// floors holds each tokens-mode chain's lowest unverified height, by prefix, which its verifier
	// writes and its pruner reads.
	floors map[string]*pruner.Floor

	healthServer *server.HealthServer
	metrics      *server.HostMetrics
	instruments  hostMetrics

	// mostRecentBlockReceived uint64

	pruners []*pruner.Pruner // One document pruner per chain with all its tables stored
	// pruneGuardStop context.CancelFunc // Stops the prune guard goroutine

	verifiers sync.WaitGroup // One block verifier per enabled tokens-mode chain
}

// StartHosting starts the host application with the provided configuration. It initializes DefraDB, sets up the view manager and health server, and optionally subscribes to ShinzoHub events. This is the main entry point for starting the host.
func StartHosting(cfg *config.Config) (*Host, error) {
	return StartHostingWithEventSubscription(cfg)
}

// StartHostingWithEventSubscription starts the host with optional event subscription to ShinzoHub for view registrations and other events. This is the main entry point for starting the host application.
func StartHostingWithEventSubscription(cfg *config.Config) (*Host, error) { //nolint:funlen // TODO: fix funlen
	if cfg == nil {
		cfg = DefaultConfig
	}

	// main initializes the logger; this fallback covers library and test callers.
	if logger.Sugar == nil {
		logger.Init(cfg.Logger.Development, "./logs")
	}

	// Load ACP middleware configuration from the environment before any
	// defradb work so a misconfigured host fails fast instead of starting
	// up ungated.
	acpCfg, err := acp.LoadConfigFromEnv()
	if err != nil {
		return nil, fmt.Errorf("acp config: %w", err)
	}

	// Configure DefraDB logging - set to error level to hide INFO logs from HTTP requests
	corelog.SetConfigOverride("http", corelog.Config{
		Level: corelog.LevelError,
	})

	// LoadConfig requires at least one chain; a config built in code may hold none.
	if len(cfg.Chains) == 0 {
		return nil, ErrNoChains
	}
	// A config built in code does not go through LoadConfig's check.
	if err := config.CheckChainSettings(cfg); err != nil {
		return nil, err
	}
	// The evidence codec's rule checks a tokens-mode chain's caip2, signers, required and assets.
	// It runs here, and not in LoadConfig, so a config built in code is checked too.
	for _, c := range cfg.Chains {
		if c.Mode != chain.ModeTokens {
			continue
		}
		if _, err := rule.New(c.RuleConfig()); err != nil {
			return nil, fmt.Errorf("chain %s: %w", c.Prefix, err)
		}
	}
	// The event filter and snapshots use only the first chain. Config allows them only on a host
	// serving one chain, and that host does not start when its chain is disabled.
	served := cfg.Chains[0]
	collections := chain.EVM(served.Prefix)

	// Every configured chain gets a cutoff and a retention-rule entry in pruned, in cfg.Chains order.
	// Only chains with all their tables stored get a pruner below.
	var pruned []prunedChain
	var rule *RetentionRule
	if cfg.Pruner.Enabled {
		for _, c := range cfg.Chains {
			pruned = append(pruned, prunedChain{collections: pruner.CollectionConfigFor(c.Collections()), cutoff: &pruner.Cutoff{}})
		}
		// With snapshots enabled the pruners retain history and never set a cutoff.
		if !cfg.HostConfig.Snapshot.Enabled {
			rule = NewRetentionRule(pruned)
		}
	}
	// A nil *RetentionRule stored in the interface would not be nil.
	var retentionRule client.RetentionRule
	if rule != nil {
		retentionRule = rule
	}
	var replicationFilter client.ReplicationFilter
	eventFilter := NewEventReplicationFilter(cfg.Shinzo.EventFilter, collections)
	if eventFilter != nil {
		replicationFilter = eventFilter
	}

	// wazero runs lens transforms in pure Go. wasmtime is the upstream default,
	// but a wasm trap inside wasmtime crosses cgo as a Rust panic and Go cannot
	// recover from it, so the host process dies. wazero returns traps as Go errors.
	nodeOpts := options.Node()
	nodeOpts.DB().SetLensRuntime("wazero")

	// DefraDB would start its API in node.Start, before StartDefraInstance applies the schema. The
	// host serves it after that (startAPIServer).
	nodeOpts.SetDisableAPI(true)

	resolveCollections := func(cols []client.Collection) {
		if rule != nil {
			names := rule.ResolveCollections(cols)
			logger.Sugar.Infof("Retention rule active on %d collections (%s)", len(names), strings.Join(names, ", "))
		}
		if eventFilter != nil {
			eventFilter.ResolveCollections(cols)
		}
	}

	internalCfg := cfg.ToInternalConfig()
	applier := &chainsApplier{schemaCfg: cfg.Schema, chains: cfg.Chains}
	defraNode, networkHandler, err := defradb.StartDefraInstance(
		internalCfg,
		applier,
		[]options.Enumerable[options.NodeOptions]{nodeOpts},
		replicationFilter,
		retentionRule,
		resolveCollections,
	)
	if err != nil {
		return nil, fmt.Errorf("error starting defra instance: %w", err)
	}

	// P2P peers will be added after ViewManager is initialized (see below)

	ctx := context.Background()

	enabled := make([]chain.Collections, len(applier.enabled))
	enabledPrefixes := make([]string, len(applier.enabled))
	for i, c := range applier.enabled {
		enabled[i] = c.Collections()
		enabledPrefixes[i] = c.Prefix
	}

	// Recording the served-query attesting set needs each enabled chain's observed attesters: the
	// chain's block-signature workers populate its set and the serve path snapshots the set of the
	// chain a billed view reads. Built only when recording is on so the workers skip it otherwise.
	var attesters map[string]*observedAttesters
	if acpCfg.Enabled && acpCfg.ASBaseURL != "" {
		window := acpCfg.AttesterWindow
		if window <= 0 {
			window = DefaultAttesterWindow
		}
		attesters = make(map[string]*observedAttesters, len(applier.enabled))
		for _, c := range applier.enabled {
			attesters[c.Prefix] = newObservedAttesters(window)
		}
	}

	// The endpoints report every configured chain, enabled or not, in config order, then the removed
	// chains.
	chainMetrics := make([]*server.ChainMetrics, len(cfg.Chains))
	for i, c := range cfg.Chains {
		chainMetrics[i] = &server.ChainMetrics{
			Prefix:  c.Prefix,
			Enabled: slices.Contains(enabledPrefixes, c.Prefix),
			Tokens:  c.Mode == chain.ModeTokens,
			Reason:  applier.reasons[c.Prefix],
		}
		if pruned != nil {
			chainMetrics[i].Cutoff = pruned[i].cutoff
		}
	}
	for _, prefix := range applier.removed {
		chainMetrics = append(chainMetrics, &server.ChainMetrics{Prefix: prefix, Reason: server.ReasonRemoved})
	}
	newHost := &Host{
		DefraNode:              defraNode,
		NetworkHandler:         networkHandler,
		chains:                 enabled,
		blockSignatureVerifier: attestation.NewBlockSignatureVerifier(blockSignatureCacheSize),
		blockCIDCollector:      attestation.NewBlockCIDCollector(),
		webhookCleanupFunction: func() {},
		LensRegistryPath:       cfg.HostConfig.LensRegistryPath,
		config:                 cfg,
		metrics:                server.NewHostMetrics(chainMetrics...),
		instruments:            newHostMetrics(enabled),
		attesters:              attesters,
		floors:                 make(map[string]*pruner.Floor),
	}
	for _, c := range cfg.Chains {
		if c.Mode == chain.ModeTokens {
			newHost.floors[c.Prefix] = &pruner.Floor{}
		}
	}
	logger.Sugar.Info("🔐 Block signature verifier initialized")

	// The attestation listener subscribes before the host dials any peer, so it sees every update
	// from the peers it dials. Updates delivered before this point, such as from a peer that dialled
	// this host first, are not attested. The Host is built first because the listener needs its
	// verifier.
	updates, err := defraNode.DB.Events().Subscribe(event.UpdateName)
	if err != nil {
		return nil, fmt.Errorf("subscribe to DefraDB updates: %w", err)
	}
	processingCtx, processingCancel := context.WithCancel(context.Background())
	newHost.processingCancel = processingCancel
	started := false
	defer func() {
		if !started {
			processingCancel()
		}
	}()
	listenerDone := make(chan struct{})
	newHost.listenerDone = listenerDone
	go func() {
		defer close(listenerDone)
		newHost.startEventBusListener(processingCtx, updates)
	}()

	// Bootstrap from historical snapshots before P2P starts
	if cfg.HostConfig.Snapshot.Enabled && cfg.HostConfig.Snapshot.IndexerURL != "" && len(cfg.HostConfig.Snapshot.HistoricalRanges) > 0 {
		bootstrapFromSnapshots(ctx, defraNode, collections, cfg.HostConfig.Snapshot)
	}

	// View manager has to be built before the ACP middleware because the
	// middleware's view registry adapts the manager's accessors.
	viewManager := view.NewManager(defraNode, cfg.HostConfig.LensRegistryPath, enabledPrefixes...)
	if err := viewManager.RefuseUnservedViews(ctx); err != nil {
		return nil, fmt.Errorf("refuse views on unserved chains: %w", err)
	}

	apiHandler, err := defradbHttp.NewHandler(defraNode.DB, defraNode.Options())
	if err != nil {
		return nil, fmt.Errorf("defradb handler: %w", err)
	}
	var handler http.Handler = apiHandler
	var acpMiddleware *acp.Middleware
	if acpCfg.Enabled {
		acpMiddleware, err = newACPMiddleware(acpCfg, internalCfg, cfg.Shinzo.HubBaseURL, defraNode, viewManager, viewAttesters(viewManager, attesters))
		if err != nil {
			return nil, fmt.Errorf("acp middleware: %w", err)
		}
		handler = acpMiddleware.Wrap(apiHandler)
	}
	// startAPIServer sets defraNode.APIURL, which the playground proxy below and the health probe use.
	apiServer, err := startAPIServer(ctx, handler, cfg.DefraDB.URL, defraNode)
	if err != nil {
		return nil, fmt.Errorf("api server: %w", err)
	}

	// Log API URL
	if defraNode.APIURL != "" {
		fmt.Printf("🚀 Host HTTP API available at %s\n", defraNode.APIURL)
		fmt.Printf("📊 GraphQL endpoint at %s/api/v0/graphql\n", defraNode.APIURL)
	}

	// Start playground server if enabled
	// We start our own HTTP server that serves the playground UI and proxies
	// API requests to defradb's API server
	var playgroundServer *http.Server
	if isPlaygroundEnabled() && defraNode.APIURL != "" {
		playgroundHandler, err := playgroundserver.NewServer(defraNode.APIURL)
		if err != nil {
			return nil, fmt.Errorf("failed to create playground server: %w", err)
		}

		// Start playground server on a different port (defradb port + 1)
		// Parse the defradb URL to get the port and increment it
		playgroundAddr := cfg.DefraDB.URL
		if defraNode.APIURL != "" {
			playgroundAddr = defraNode.APIURL
		}
		playgroundAddr, err = incrementPort(playgroundAddr)
		if err != nil {
			return nil, fmt.Errorf("failed to retrieve defra url: %w", err)
		}

		playgroundServer = &http.Server{
			Addr:              playgroundAddr,
			Handler:           playgroundHandler,
			ReadHeaderTimeout: defaultTimeout,
		}

		go func() {
			if err := playgroundServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Sugar.Errorf("Playground server error: %v", err)
			}
		}()

		fmt.Printf("🧪 GraphQL Playground available at http://%s\n", playgroundAddr)
		fmt.Printf("   (Playground proxies API requests to defradb at %s)\n", defraNode.APIURL)
	}

	newHost.viewManager = viewManager
	newHost.apiServer = apiServer
	newHost.apiHandler = apiHandler
	newHost.acpMiddleware = acpMiddleware
	newHost.playgroundServer = playgroundServer

	newHost.instruments.gaugesRegistration = registerHostGauges(newHost)

	// Hook up metrics callback for view tracking
	newHost.viewManager.SetMetricsCallback(func() *server.HostMetrics {
		return newHost.metrics
	})

	// Build RPC, WebSocket, and LCD URLs from the hub hostname (e.g. "testnet.shinzo.network").
	hubURLs := deriveShinzoHubURLs(cfg.Shinzo.HubBaseURL)
	rpcURL, wsURL, lcdURL := hubURLs.rpc, hubURLs.ws, hubURLs.lcd

	// One client serves both the startup backfill and the live-event hydration.
	var rpcClient *shinzohub.RPCClient
	if rpcURL != "" {
		rpcClient = shinzohub.NewRPCClient(lcdURL, defraNode)
	}

	// Fetch views from ShinzoHub if RPC URL is configured
	var hubViews []view.View
	logger.Sugar.Infof("ShinzoHub base URL: %s", rpcURL)
	if rpcClient != nil {
		logger.Sugar.Infof("🔍 Querying ShinzoHub for registered views: %s", rpcURL)
		fetchedViews, totalCount, err := rpcClient.FetchAllRegisteredViews(context.Background())
		if err != nil {
			logger.Sugar.Warnf("⚠️ Failed to fetch views from ShinzoHub: %v", err)
		} else {
			logger.Sugar.Infof("📋 Found %d views from ShinzoHub", totalCount)
			// Debug log the SDL schema for each fetched view
			for i, view := range fetchedViews {
				logger.Sugar.Debugf("🔍 View %d/%d: %s", i+1, len(fetchedViews), view.Name)
				logger.Sugar.Debugf("📄 SDL for %s:\n%s", view.Name, view.Data.Sdl)
				logger.Sugar.Debugf("🎯 Query for %s:\n%s", view.Name, view.Data.Query)
			}
		}
		logger.Sugar.Infof("📋 Found %d views from ShinzoHub", totalCount)
		hubViews = fetchedViews
	} else {
		logger.Sugar.Info("📋 No ShinzoHub base URL configured - skipping remote view fetch")
	}

	logger.Sugar.Debug("Loading %d views from ShinzoHub", len(hubViews))
	if err := newHost.viewManager.LoadAndRegisterViews(context.Background(), hubViews); err != nil {
		logger.Sugar.Warnf("Failed to load views on startup: %v", err)
	}

	logger.Sugar.Info("🎯 ViewManager initialized")

	// Add bootstrap peers and start P2P network (deferred until ViewManager is ready)
	if networkHandler != nil {
		logger.Sugar.Info("▶️ Adding P2P peers and starting network...")

		peerAddrs := slices.Clone(cfg.DefraDB.P2P.BootstrapPeers)
		for _, c := range applier.enabled {
			for _, g := range c.Generators {
				if g.Peer != "" {
					peerAddrs = append(peerAddrs, g.Peer)
				}
			}
		}

		// Resolve bootstrap peers: auto-discover peer IDs for addresses that don't include them
		discoveryTimeout := time.Duration(cfg.DefraDB.P2P.PeerDiscoveryTimeoutMs) * time.Millisecond
		bootstrapPeers := resolveBootstrapPeers(context.Background(), peerAddrs, discoveryTimeout)
		// A generator's peer may also be listed as a bootstrap peer or under another chain.
		slices.Sort(bootstrapPeers)
		bootstrapPeers = slices.Compact(bootstrapPeers)
		logger.Sugar.Infof("▶️ Adding %d P2P peers and starting network...", len(bootstrapPeers))

		for _, peer := range bootstrapPeers {
			if err := networkHandler.AddPeer(peer); err != nil {
				logger.Sugar.Warnf("Failed to add peer %s: %v", peer, err)
			} else {
				logger.Sugar.Infof("✅ Added P2P peer: %s", peer)
			}
		}

		if err := networkHandler.StartNetwork(); err != nil {
			logger.Sugar.Warnf("Failed to start P2P network: %v", err)
		} else {
			logger.Sugar.Info("✅ P2P network started")
		}
	}

	if wsURL != "" {
		cancel, channel, err := shinzohub.StartEventSubscription(wsURL, rpcClient)

		cancellableContext, cancelEventHandler := context.WithCancel(context.Background())
		go func() { newHost.handleIncomingEvents(cancellableContext, channel) }()

		newHost.webhookCleanupFunction = func() {
			cancel()
			cancelEventHandler()
		}

		if err != nil {
			return nil, fmt.Errorf("error starting event subscription: %w", err)
		}
	}

	// Initialize and start health server
	healthDefraURL := defraProbeAddress(defraNode, cfg.DefraDB.URL)

	port := cfg.HostConfig.HealthServerPort
	if port == 0 {
		port = 8080
	}
	newHost.healthServer = server.NewHealthServer(port, newHost, healthDefraURL, newHost.metrics, lcdURL)

	// Start health server in background
	go func() {
		if err := newHost.healthServer.Start(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Sugar.Errorf("Health server failed: %v", err)
		}
	}()

	metricsURL := fmt.Sprintf("http://localhost:%d/metrics", port)
	healthURL := fmt.Sprintf("http://localhost:%d/health", port)
	logger.Sugar.Infof("📊 Metrics available at: %s", metricsURL)
	logger.Sugar.Infof("🏥 Health available at: %s", healthURL)

	// Initialize the pruners for removing old replicated blocks
	if cfg.Pruner.Enabled && defraNode != nil {
		cfg.Pruner.SetDefaults()

		for i, c := range cfg.Chains {
			// Only enabled chains and chains disabled for drift have all their tables stored.
			if reason := applier.reasons[c.Prefix]; reason != "" && reason != server.ReasonSchemaDrift {
				continue
			}
			chainCfg := cfg.Pruner
			if c.MaxBlocks > 0 {
				chainCfg.MaxBlocks = c.MaxBlocks
			}
			p := pruner.NewPruner(&chainCfg, defraNode, pruned[i].cutoff, pruned[i].collections)
			p.SetRetainHistory(cfg.HostConfig.Snapshot.Enabled)
			p.SetFloor(newHost.floors[c.Prefix])
			p.SetMinAttestations(cfg.Shinzo.MinimumAttestations)

			if err := p.Start(ctx); err != nil {
				logger.Sugar.Warnf("Failed to start pruner: %v (chain: %s)", err, c.Prefix)
			}

			newHost.pruners = append(newHost.pruners, p)
		}
	}

	if defraNode != nil {
		documentsClient := schema.NewSchemaHTTPClient(cfg.Schema)
		for _, c := range applier.enabled {
			if c.Mode != chain.ModeTokens {
				continue
			}
			v, err := verifier.New(defraNode, c, c.Collections(), newHost.verifierHooks(c, documentsClient))
			if err != nil {
				return nil, err
			}
			newHost.verifiers.Go(func() { v.Run(processingCtx) })
		}
	}

	go newHost.reportStats(processingCtx, statsInterval, logger.Sugar)

	if cfg.HostConfig.OpenBrowserOnStart {
		go func() {
			time.Sleep(openBrowserDelaySecs * time.Second)
			if err := openBrowser(metricsURL); err != nil {
				logger.Sugar.Debugf("Could not open browser automatically: %v", err)
			} else {
				logger.Sugar.Infof("🌐 Opened metrics page in browser")
			}
			if err := openBrowser(healthURL); err != nil {
				logger.Sugar.Debugf("Could not open browser automatically: %v", err)
				logger.Sugar.Infof("📊 Health available at: %s", healthURL)
			} else {
				logger.Sugar.Infof("🌐 Opened health page in browser: %s", healthURL)
			}
		}()
	}

	started = true
	return newHost, nil
}

// IsHealthy reports whether the host has a DefraDB node. The health server uses it to decide
// whether the host is ready to serve requests.
func (h *Host) IsHealthy() bool {
	return h.DefraNode != nil
}

// ChainStatuses returns each configured chain's status, in config order, then each removed chain's,
// or nil without host metrics.
func (h *Host) ChainStatuses() []server.ChainStatus {
	if h.metrics == nil {
		return nil
	}
	return h.metrics.ChainStatuses()
}

// ProcessViewRegistrationEvent processes a view registration event.
func (h *Host) ProcessViewRegistrationEvent(ctx context.Context, event shinzohub.ViewRegisteredEvent) error {
	if h.viewManager == nil {
		return ErrViewManagerNil
	}

	// Validate view has required fields
	if event.View.Data.Query == "" {
		return fmt.Errorf("view %s: %w", event.View.Name, ErrViewMissingQuery)
	}
	if event.View.Data.Sdl == "" {
		return fmt.Errorf("view %s: %w", event.View.Name, ErrViewMissingSDL)
	}

	// Register view
	if err := h.viewManager.RegisterView(ctx, &event.View); err != nil {
		return fmt.Errorf("failed to register view %s: %w", event.View.Name, err)
	}

	// Persist to registry (with any auto-corrections applied)
	if err := view.SaveViewToRegistry(h.LensRegistryPath, event.View); err != nil {
		logger.Sugar.Warnf("Failed to persist view %s: %v", event.View.Name, err)
	}

	return nil
}

// GetPeerInfo returns information about the host's P2P network status, including whether P2P is enabled, the host's own peer ID and addresses, and a list of currently connected peers. This is used for monitoring and debugging the P2P network status of the host.
func (h *Host) GetPeerInfo() (*server.P2PInfo, error) {
	p2pInfo := &server.P2PInfo{
		Enabled:  h.NetworkHandler != nil,
		PeerInfo: []server.PeerInfo{},
	}

	if h.DefraNode == nil || h.NetworkHandler == nil {
		return p2pInfo, nil
	}

	ctx := context.Background()

	// Get this node's own peer info (listening addresses)
	ownAddresses, err := h.DefraNode.DB.PeerInfo(ctx)
	if err != nil {
		logger.Sugar.Warnf("Failed to get peer info from DefraDB: %v", err)
		return p2pInfo, nil
	}
	ownPeers, _ := defradb.BootstrapIntoPeers(ownAddresses)

	if len(ownPeers) > 0 {
		var addresses []string
		for _, p := range ownPeers {
			addresses = append(addresses, p.Addresses...)
		}
		p2pInfo.Self = &server.PeerInfo{
			ID:        ownPeers[0].ID,
			Addresses: addresses,
		}
	}

	// Get actually connected peers
	activePeerStrings, err := h.DefraNode.DB.ActivePeers(ctx)
	if err != nil {
		activePeerStrings = nil // P2P not ready, treat as no peers
	}
	activePeers, _ := defradb.BootstrapIntoPeers(activePeerStrings)

	// Deduplicate peers by ID and merge addresses
	peerMap := make(map[string]*server.PeerInfo)
	for _, peer := range activePeers {
		if existing, ok := peerMap[peer.ID]; ok {
			existing.Addresses = append(existing.Addresses, peer.Addresses...)
		} else {
			peerMap[peer.ID] = &server.PeerInfo{
				ID:        peer.ID,
				Addresses: peer.Addresses,
			}
		}
	}
	for _, p := range peerMap {
		p2pInfo.PeerInfo = append(p2pInfo.PeerInfo, *p)
	}

	return p2pInfo, nil
}

// SignMessages signs a message using both DefraDB node keys and P2P keys, returning the signed messages for attestation registration and peer ID registration. This is used for proving ownership of the host in the attestation system and P2P network.
func (h *Host) SignMessages(message string) (server.DefraPKRegistration, server.PeerIDRegistration, error) {
	// Use the signer package approach like the indexer
	signedMsg, err := signer.SignWithDefraKeys(message, h.DefraNode, h.config.ToInternalConfig())
	if err != nil {
		return server.DefraPKRegistration{}, server.PeerIDRegistration{}, err
	}

	// Sign with peer ID
	peerSignedMsg, err := signer.SignWithP2PKeys(message, h.DefraNode, h.config.ToInternalConfig())
	if err != nil {
		return server.DefraPKRegistration{}, server.PeerIDRegistration{}, err
	}

	// Get node and peer public keys from signer helpers
	nodePubKey, err := h.GetNodePublicKey()
	if err != nil {
		return server.DefraPKRegistration{}, server.PeerIDRegistration{}, fmt.Errorf("failed to get node public key: %w", err)
	}

	peerPubKey, err := h.GetPeerPublicKey()
	if err != nil {
		return server.DefraPKRegistration{}, server.PeerIDRegistration{}, fmt.Errorf("failed to get peer public key: %w", err)
	}

	return server.DefraPKRegistration{
		PublicKey:   nodePubKey,
		SignedPKMsg: signedMsg,
	}, server.PeerIDRegistration{
		PeerID:        peerPubKey,
		SignedPeerMsg: peerSignedMsg,
	}, nil
}

// GetNodePublicKey retrieves the public key of the DefraDB node using the signer package. This is used for attestation registration and verification.
func (h *Host) GetNodePublicKey() (string, error) {
	return signer.GetDefraPublicKey(h.DefraNode, h.config.ToInternalConfig())
}

// GetPeerPublicKey retrieves the P2P public key of the host using the signer package. This is used for peer ID registration and verification in the P2P network.
func (h *Host) GetPeerPublicKey() (string, error) {
	return signer.GetP2PPublicKey(h.DefraNode, h.config.ToInternalConfig())
}

// incrementPort takes a URL string, parses it, increments the port by 1, and returns the modified URL string. It handles URLs with or without protocols and returns an error if the URL is invalid or the port cannot be parsed.
func incrementPort(apiURL string) (string, error) {
	// Ensure URL has protocol
	if !strings.HasPrefix(apiURL, "http://") && !strings.HasPrefix(apiURL, "https://") {
		apiURL = "http://" + apiURL
	}

	parsed, err := url.Parse(apiURL)
	if err != nil {
		return "", fmt.Errorf("invalid URL %s: %w", apiURL, err)
	}

	host, portStr, err := net.SplitHostPort(parsed.Host)
	if err != nil {
		return "", fmt.Errorf("invalid host:port %s: %w", parsed.Host, err)
	}

	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", fmt.Errorf("invalid port %s: %w", portStr, err)
	}

	return net.JoinHostPort(host, strconv.Itoa(port+1)), nil
}

// Close stops the ShinzoHub event subscription, the event listener, the P2P network and the pruners,
// shuts down the playground and API servers, drains the in-flight billing service records, and
// closes the DefraDB node.
func (h *Host) Close(ctx context.Context) error {
	h.instruments.unregister()
	h.webhookCleanupFunction()
	h.processingCancel()
	if h.listenerDone != nil {
		select {
		case <-h.listenerDone:
		case <-ctx.Done():
		}
	}
	// The verifiers query DefraDB, so they stop before it closes, within the same budget.
	verifiersDone := make(chan struct{})
	go func() {
		h.verifiers.Wait()
		close(verifiersDone)
	}()
	select {
	case <-verifiersDone:
	case <-ctx.Done():
	}

	if h.NetworkHandler != nil {
		if err := h.NetworkHandler.StopNetwork(); err != nil {
			fmt.Printf("Error stopping P2P network: %v\n", err)
		}
	}

	// Each pruner stops in its own goroutine, so no pruner waits for another's cycle before it is
	// signalled, and all of them share the one budget.
	var stopping sync.WaitGroup
	for _, p := range h.pruners {
		stopping.Go(func() { p.Stop(ctx) })
	}
	stopping.Wait()
	h.pruners = nil

	// Close the playground server if it's running
	if h.playgroundServer != nil {
		if err := h.playgroundServer.Shutdown(ctx); err != nil {
			fmt.Printf("Error shutting down playground server: %v\n", err)
		}
	}

	// The health server's handlers read the host and query DefraDB, so it stops before DefraDB closes.
	if h.healthServer != nil {
		if err := h.healthServer.Stop(ctx); err != nil {
			fmt.Printf("Error shutting down health server: %v\n", err)
		}
	}

	// Shut down the API server before closing defradb; its handler calls into defraNode.DB.
	if h.apiServer != nil {
		if err := h.apiServer.Shutdown(ctx); err != nil {
			fmt.Printf("Error shutting down API server: %v\n", err)
		}
	}
	// DefraDB's Close closes only an API handler it created itself.
	if h.apiHandler != nil {
		h.apiHandler.Close()
	}

	// The server no longer accepts requests, so drain the service records it
	// already spawned before exit; they post to the accounting service, not defradb.
	if h.acpMiddleware != nil {
		h.acpMiddleware.Drain(ctx)
	}

	// ViewManager cleanup (no explicit close needed - just log)
	if h.viewManager != nil {
		logger.Sugar.Infof("🎯 ViewManager shutdown: %d active views", h.viewManager.GetViewCount())
	}

	// Close the DefraDB node
	if h.DefraNode != nil {
		return h.DefraNode.Close(ctx)
	}

	return nil
}

// buildRecording constructs service-record submission when an accounting service
// URL is configured; otherwise the gate serves without recording. attesters
// supplies the observed attesting set snapshotted into each record for the chain
// the billed view reads.
func buildRecording(acpCfg acp.Config, internalCfg *defradb.Config, defraNode *node.Node, attesters func(view string) []string) (*acp.Recording, error) {
	if acpCfg.ASBaseURL == "" {
		return nil, nil //nolint:nilnil // (nil recording, nil error) signals billing is disabled, a valid state
	}
	nodeKey, err := signer.NodeECDSAKey(defraNode, internalCfg)
	if err != nil {
		return nil, fmt.Errorf("load node key for recording: %w", err)
	}
	client := accounting.NewClient(acpCfg.ASBaseURL, acp.DefaultRecordTimeout)
	return &acp.Recording{
		Recorder:  accounting.NewRecorder(client, nodeKey, acpCfg.ChainID),
		Attesters: attesters,
	}, nil
}

// newACPMiddleware builds the ACP middleware, which gates GraphQL requests to acp.GraphQLPath: a
// balance check against the hub and, when an accounting service is configured, service-record
// submission.
func newACPMiddleware(
	acpCfg acp.Config,
	internalCfg *defradb.Config,
	hubBaseURL string,
	defraNode *node.Node,
	viewManager *view.Manager,
	attesters func(view string) []string,
) (*acp.Middleware, error) {
	if hubBaseURL == "" {
		return nil, errHubBaseURLMissing
	}
	// The host reads the hub over its Cosmos LCD (REST) port.
	lcdURL := deriveShinzoHubURLs(hubBaseURL).lcd
	hubClient := shinzohub.NewRPCClient(lcdURL, defraNode)
	epochClock := acp.NewEpochClock(hubClient, acpCfg.EpochLength, epochPollInterval)
	// "shinzo" is the chain's bech32 account prefix: the recovered EVM payer is
	// encoded to it for the x/querybalance lookup.
	authz := acp.NewBalanceAuthorizer(hubClient, epochClock, acpCfg.MinBalance(), "shinzo")

	registry := acp.NewViewRegistry(viewManager)

	recording, err := buildRecording(acpCfg, internalCfg, defraNode, attesters)
	if err != nil {
		return nil, err
	}
	return acp.NewMiddleware(authz, registry, acpCfg.ChainID, acp.DefaultRequestMaxAge, recording, logger.Sugar), nil
}

// startAPIServer serves handler on defraURL, points defraNode.APIURL at the bound address, and
// waits for the server to answer a health check before returning. Caller shuts the returned server
// down via Host.Close.
func startAPIServer(ctx context.Context, handler http.Handler, defraURL string, defraNode *node.Node) (*defradbHttp.Server, error) {
	// Bind on host:port. Loopback hosts (localhost, 127.0.0.1, ::1) are
	// promoted to 0.0.0.0 so the same listener accepts both external
	// connections and in-process loopback calls (e.g. healthcheck probes).
	host, port, splitErr := net.SplitHostPort(defraURL)
	if splitErr != nil {
		return nil, fmt.Errorf("parse defraURL %q: %w", defraURL, splitErr)
	}
	if host == "" || host == "localhost" || host == "127.0.0.1" || host == "::1" {
		host = "0.0.0.0"
	}
	listenAddr := net.JoinHostPort(host, port)

	server, err := defradbHttp.NewServer(handler, options.NodeHTTP().SetAddress(listenAddr))
	if err != nil {
		return nil, fmt.Errorf("defradb server: %w", err)
	}
	if err := server.SetListener(); err != nil {
		return nil, fmt.Errorf("listener: %w", err)
	}

	go func() {
		if err := server.Serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Sugar.Errorf("API server stopped: %v", err)
		}
	}()

	defraNode.APIURL = server.Address()

	healthCtx, cancel := context.WithTimeout(ctx, apiHealthCheckTimeout)
	defer cancel()

	healthClient, err := defradbHttp.NewClient(server.Address())
	if err != nil {
		_ = server.Shutdown(ctx)
		return nil, fmt.Errorf("health client: %w", err)
	}
	if err := healthClient.HealthCheck(healthCtx); err != nil {
		_ = server.Shutdown(ctx)
		return nil, fmt.Errorf("health check: %w", err)
	}

	return server, nil
}

// apiHealthCheckTimeout bounds the post-listen health check on the
// API server. The server is local; a slow response indicates
// startup is wedged and the host should fail rather than hang.
const apiHealthCheckTimeout = 5 * time.Second

// epochPollInterval bounds how often the balance gate re-reads the hub height to
// learn the current settlement epoch. Balances only change at epoch close, so a
// coarse interval is enough to invalidate the per-payer cache in time.
const epochPollInterval = 30 * time.Second

// GetMetricsHandler returns an HTTP handler for the metrics endpoint.
func (h *Host) GetMetricsHandler() http.Handler {
	if h.metrics == nil {
		// Return a handler that returns empty metrics if not initialized
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"error": "metrics not initialized"}`))
		})
	}
	return h.metrics
}

func (h *Host) handleIncomingEvents(ctx context.Context, channel <-chan shinzohub.ShinzoEvent) {
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-channel:
			if !ok {
				return // Event channel closed
			}

			// Process view registration events using the new ViewRegistrationHandler
			if registeredEvent, ok := event.(*shinzohub.ViewRegisteredEvent); ok {
				logger.Sugar.Infof("📋 Received new view registration: %s (creator: %s)", registeredEvent.View.Name, registeredEvent.Creator)

				// Process the event through the ViewRegistrationHandler
				// check that request is complete : decodes and lens is not nil
				// call ensure wasm
				// call view.RegisterView

				// Process the event through the ViewRegistrationHandler
				// 1. Check that request is complete: Query, SDL, and Lenses are present
				if registeredEvent.View.Data.Query == "" {
					logger.Sugar.Errorf("❌ View %s missing query - skipping registration", registeredEvent.View.Name)
					continue
				}
				if registeredEvent.View.Data.Sdl == "" {
					logger.Sugar.Errorf("❌ View %s missing SDL - skipping registration", registeredEvent.View.Name)
					continue
				}

				// 2. Register the view with ViewManager and persist to registry
				if h.viewManager != nil {
					err := h.viewManager.RegisterView(ctx, &registeredEvent.View)
					switch {
					case errors.Is(err, view.ErrViewChainNotServed):
						// The host receives every registered view, so one on a chain it does not serve is expected.
						logger.Sugar.Debugf("View %s not registered: %v", registeredEvent.View.Name, err)
					case err != nil:
						logger.Sugar.Errorf("❌ Failed to register view %s: %v", registeredEvent.View.Name, err)
					default:
						// 3. Persist view to registry for next startup (with any auto-corrections applied)
						if err := view.SaveViewToRegistry(h.LensRegistryPath, registeredEvent.View); err != nil {
							logger.Sugar.Warnf("⚠️ Failed to persist view %s: %v", registeredEvent.View.Name, err)
						}
						logger.Sugar.Infof("✅ Successfully registered view %s", registeredEvent.View.Name)
					}
				} else {
					logger.Sugar.Warn("ViewManager not initialized - cannot register view")
				}
			} else {
				logger.Sugar.Debugf("Received unknown event type: %+v", event)
			}
		}
	}
}

// monitorHighestBlockNumber has been removed - block monitoring is now handled
// by the event-driven processAllViews goroutine for better efficiency

// StartHostingWithTestConfig starts the host with a test configuration, including a temporary DefraDB store path and dynamic health server port. This is used for testing to avoid conflicts with existing instances and to ensure isolation.
func StartHostingWithTestConfig(t *testing.T) (*Host, error) {
	testConfig := *DefaultConfig
	testConfig.DefraDB.Store.Path = t.TempDir()
	testConfig.DefraDB.URL = "127.0.0.1:0"

	// Set start height to 0 for tests to process all documents
	testConfig.Shinzo.StartHeight = 0

	// Create host with dynamic health server port
	host, err := StartHosting(&testConfig)
	if err != nil {
		return nil, err
	}

	// Override health server with dynamic port for tests
	if host.healthServer != nil {
		// Stop the configured health server
		ctx, cancel := context.WithTimeout(context.Background(), healthServerShutdownTimeoutSecs*time.Second)
		defer cancel()
		_ = host.healthServer.Stop(ctx)

		// Find an available port
		listener, err := net.Listen("tcp", ":0") //nolint:gosec
		if err != nil {
			return nil, fmt.Errorf("failed to find available port: %w", err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		_ = listener.Close()

		// Create new health server with dynamic port
		healthDefraURL := defraProbeAddress(host.DefraNode, testConfig.DefraDB.URL)
		testLCDURL := deriveShinzoHubURLs(testConfig.Shinzo.HubBaseURL).lcd
		host.healthServer = server.NewHealthServer(port, host, healthDefraURL, host.metrics, testLCDURL)

		// Start the new health server
		go func() {
			if err := host.healthServer.Start(); err != nil && !strings.Contains(err.Error(), "Server closed") && !strings.Contains(err.Error(), "address already in use") {
				logger.Sugar.Errorf("Health server failed: %v", err)
			}
		}()

		logger.Sugar.Infof("🏥 Health server started on port %d", port)
	}

	return host, nil
}

// isPlaygroundEnabled checks the environment variable to determine if the GraphQL Playground should be enabled. This allows for dynamic control over the playground feature without changing code, which is useful for testing and different deployment environments.
func isPlaygroundEnabled() bool {
	return playgroundEnabled
}

// RegisterViewWithManager registers a view and manages its lifecycle.
func (h *Host) RegisterViewWithManager(ctx context.Context, v view.View) error {
	if h.viewManager == nil {
		return ErrViewManagerNil
	}
	return h.viewManager.RegisterView(ctx, &v)
}

// GetActiveViewNames returns names of all active views.
func (h *Host) GetActiveViewNames() []string {
	if h.viewManager == nil {
		return []string{}
	}
	return h.viewManager.GetActiveViewNames()
}

// execCommand is the function used to create exec.Cmd instances.
// Overridden in tests to avoid actually opening browsers.
var execCommand = exec.Command //nolint:gochecknoglobals

// openBrowser opens the specified URL in the default browser
// Works on macOS, Linux, and Windows.
func openBrowser(url string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = execCommand("cmd", "/c", "start", url)
	case "darwin":
		cmd = execCommand("open", url)
	case "linux":
		cmd = execCommand("xdg-open", url)
	default:
		return fmt.Errorf("platform %s: %w", runtime.GOOS, ErrUnsupportedPlatform)
	}
	return cmd.Start()
}
