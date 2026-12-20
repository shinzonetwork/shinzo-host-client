package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/shinzonetwork/shinzo-host-client/pkg/chain"
	"github.com/shinzonetwork/shinzo-host-client/pkg/defradb"
	"github.com/shinzonetwork/shinzo-host-client/pkg/pruner"
	"gopkg.in/yaml.v3"
)

// CollectionName is the name of the collection where we store Shinzo-specific documents in DefraDB.
const CollectionName = "shinzo"

// Version is the host version, for example "v0.7.1", set at build time via
// -ldflags (see the Makefile build target and the Dockerfile builder stage);
// "dev" when built without injection.
var Version = "dev" //nolint:gochecknoglobals // set at build time via -ldflags

// Default configuration values for schema fetching.
const (
	DefaultIndexerSchemaEndpoint   = "/api/v1/schema"
	DefaultSchemaHTTPClientTimeout = 30
	MaxSchemaHTTPClientTimeout     = 300
)

// ErrNegativeSchemaTimeout is returned when the schema HTTP client timeout is negative.
var ErrNegativeSchemaTimeout = fmt.Errorf("schema.http_client_timeout_secs must be non-negative")

// ErrExcessiveSchemaTimeout is returned when the schema HTTP client timeout exceeds the maximum.
var ErrExcessiveSchemaTimeout = fmt.Errorf("schema.http_client_timeout_secs must not exceed %d", MaxSchemaHTTPClientTimeout)

// ErrNoChains is returned when the chains key lists no chain.
var ErrNoChains = errors.New("chains must list at least one chain")

// ErrSnapshotChain is returned when host.snapshot is enabled on a host that does not serve Ethereum
// mainnet alone.
var ErrSnapshotChain = fmt.Errorf("host.snapshot is supported only on a host serving %s alone", chain.EthereumMainnet)

// ErrEventFilterChains is returned when the event filter is enabled on a host serving more than one
// chain.
var ErrEventFilterChains = errors.New("shinzo.event_filter is supported only on a host serving one chain")

// ErrSnapshotTokensMode is returned when host.snapshot is enabled on a tokens-mode chain.
var ErrSnapshotTokensMode = errors.New("host.snapshot is not supported on a tokens-mode chain")

// ErrEventFilterTokensMode is returned when the event filter is enabled on a tokens-mode chain.
var ErrEventFilterTokensMode = errors.New("shinzo.event_filter is not supported on a tokens-mode chain")

// ErrHistoryNotKept is returned when pruning is on with prune_history false, which would delete the
// history the setting asks to keep.
var ErrHistoryNotKept = errors.New("pruner.prune_history must be true: the node always deletes a pruned document's block history")

// DefraDBP2PConfig represents P2P configuration for DefraDB.
type DefraDBP2PConfig struct {
	Enabled                bool     `yaml:"enabled"`
	BootstrapPeers         []string `yaml:"bootstrap_peers"`
	ListenAddr             string   `yaml:"listen_addr"`
	MaxRetries             int      `yaml:"max_retries"`
	RetryBaseDelayMs       int      `yaml:"retry_base_delay_ms"`
	ReconnectIntervalMs    int      `yaml:"reconnect_interval_ms"`
	EnableAutoReconnect    bool     `yaml:"enable_auto_reconnect"`
	PeerDiscoveryTimeoutMs int      `yaml:"peer_discovery_timeout_ms"` // Timeout for auto-discovering peer IDs (default: 10000)
	// Explicit libp2p resource-manager limits. Left unset, the defradb package
	// substitutes its own defaults rather than letting libp2p autoscale, which
	// sizes itself from host memory and ignores the container's cgroup limit.
	ResourceMemoryMiB       int      `yaml:"resource_memory_mib"`       // Memory budget for the resource manager, in MiB
	ResourceFileDescriptors int      `yaml:"resource_file_descriptors"` // File descriptor budget for the resource manager
	MaxStreamsPerPeer       int      `yaml:"max_streams_per_peer"`      // Concurrent streams a single peer may open in each direction
	PincHubs                []string `yaml:"pinc_hubs"`                 // pinc relay hubs, each `04.<hex>@<ip:port>`
}

// DefraDBStoreConfig represents store configuration for DefraDB.
type DefraDBStoreConfig struct {
	Path string `yaml:"path"`
	// Badger memory configuration
	BlockCacheMB int64 `yaml:"block_cache_mb"`
	MemTableMB   int64 `yaml:"memtable_mb"`
	IndexCacheMB int64 `yaml:"index_cache_mb"`
	// Badger compaction configuration
	NumCompactors           int `yaml:"num_compactors"`
	NumLevelZeroTables      int `yaml:"num_level_zero_tables"`
	NumLevelZeroTablesStall int `yaml:"num_level_zero_tables_stall"`
	// Badger value log configuration
	ValueLogFileSizeMB int64 `yaml:"value_log_file_size_mb"`
}

// DefraDBConfig represents DefraDB configuration.
type DefraDBConfig struct {
	URL           string             `yaml:"url"`
	KeyringSecret string             `yaml:"keyring_secret"`
	P2P           DefraDBP2PConfig   `yaml:"p2p"`
	Store         DefraDBStoreConfig `yaml:"store"`
}

// LoggerConfig represents logger configuration.
type LoggerConfig struct {
	Development bool `yaml:"development"`
}

// Config represents the overall configuration for the Shinzo host application, including DefraDB, Shinzo-specific settings, logging, hosting, and pruning.
type Config struct {
	DefraDB    DefraDBConfig `yaml:"defradb"`
	Shinzo     ShinzoConfig  `yaml:"shinzo"`
	Schema     SchemaConfig  `yaml:"schema"`
	Logger     LoggerConfig  `yaml:"logger"`
	HostConfig HostConfig    `yaml:"host"`
	Pruner     pruner.Config `yaml:"pruner"`
	// Chains are the chains the host serves. A config without the key serves Ethereum mainnet.
	Chains []chain.Config `yaml:"chains"`
}

// SchemaConfig represents configuration for dynamic schema fetching.
type SchemaConfig struct {
	IndexerSchemaEndpoint string `yaml:"indexer_schema_endpoint"`
	HTTPClientTimeoutSecs int    `yaml:"http_client_timeout_secs"`
	// AuthToken is the bearer token used to authenticate schema fetch requests
	// against indexers with SCHEMA_AUTH_MODE=token (the default).
	//
	// IMPORTANT: This field uses yaml:"-", which means YAML configuration is
	// SILENTLY IGNORED. The token MUST be provided via the INDEXER_SCHEMA_ENDPOINT_AUTH_TOKEN
	// environment variable. Setting this field in config.yaml will NOT work —
	// the host will start with an empty token, causing schema fetches to
	// receive 401/503; a host starting on an empty store then refuses to start.
	AuthToken string `yaml:"-"`
}

// ShinzoConfig represents configuration specific to the Shinzo host application.
type ShinzoConfig struct {
	MinimumAttestations int    `yaml:"minimum_attestations"`
	HubBaseURL          string `yaml:"hub_base_url"` // ShinzoHub hostname only — no scheme, no port (e.g. "testnet.shinzo.network")
	StartHeight         uint64 `yaml:"start_height"`

	// P2P Control Settings
	P2PEnabled bool `yaml:"p2p_enabled"`

	// View Management Settings
	ViewInactivityTimeout string `yaml:"view_inactivity_timeout"` // Stop updating after inactivity (default: 24h)
	ViewCleanupInterval   string `yaml:"view_cleanup_interval"`   // Check for inactive views (default: 1h)
	ViewWorkerCount       int    `yaml:"view_worker_count"`       // Workers for lens transformations (default: 2)
	ViewQueueSize         int    `yaml:"view_queue_size"`         // Queue size for view processing jobs (default: 1000)

	// Attestation Processing Settings
	DocWorkerCount int `yaml:"doc_worker_count"` // Attestation workers for each enabled chain
	DocQueueSize   int `yaml:"doc_queue_size"`   // Block signatures each enabled chain's attestation queue holds

	// Event Filtering
	EventFilter EventFilterConfig `yaml:"event_filter"` // Configure filtering of P2P events
}

// EventFilterConfig configures content-based filtering of P2P events.
type EventFilterConfig struct {
	Enabled        bool              `yaml:"enabled"`         // Master switch for filtering
	Mode           string            `yaml:"mode"`            // "allowlist" (default) or "blocklist"
	CascadeFilters bool              `yaml:"cascade_filters"` // If true, filtering a tx also filters its logs/ALEs/internal transfers
	BlockRange     *BlockRangeFilter `yaml:"block_range"`     // Optional block number range filter
	Groups         []FilterGroup     `yaml:"groups"`          // Named filter groups combined with OR logic
}

// FilterGroup is a named set of contract and topic filters that can be toggled independently.
type FilterGroup struct {
	Name      string           `yaml:"name"`      // Human-readable name (e.g., "uniswap-v3")
	Enabled   bool             `yaml:"enabled"`   // Toggle this group on/off
	Contracts []ContractFilter `yaml:"contracts"` // Contract address filters
	Topics    []TopicFilter    `yaml:"topics"`    // Event topic filters
}

// ContractFilter matches events by contract address.
type ContractFilter struct {
	Address string   `yaml:"address"` // Contract address (0x...); on a Tron chain also base58, or hex with its 41
	Name    string   `yaml:"name"`    // Human-readable name for logging
	Types   []string `yaml:"types"`   // Collection types to apply to: "transaction", "log", "accessListEntry", "internalTransfer"
}

// TopicFilter matches log events by topic values.
type TopicFilter struct {
	Topic0 string `yaml:"topic0"` // Event signature hash (required)
	Topic1 string `yaml:"topic1"` // Optional indexed parameter 1
	Topic2 string `yaml:"topic2"` // Optional indexed parameter 2
	Topic3 string `yaml:"topic3"` // Optional indexed parameter 3
	Name   string `yaml:"name"`   // Human-readable name (e.g., "Swap", "Transfer")
}

// BlockRangeFilter restricts processing to a range of block numbers.
type BlockRangeFilter struct {
	MinBlock uint64 `yaml:"min_block"` // Minimum block number (inclusive)
	MaxBlock uint64 `yaml:"max_block"` // Maximum block number (inclusive), 0 = no upper limit
}

// HostConfig represents configuration specific to the Shinzo host application.
type HostConfig struct {
	LensRegistryPath   string         `yaml:"lens_registry_path"`    // At this path, we will store the lens' wasm files
	HealthServerPort   int            `yaml:"health_server_port"`    // Port for the health server (default: 8080)
	OpenBrowserOnStart bool           `yaml:"open_browser_on_start"` // Auto-open metrics page in browser on startup (default: false)
	Snapshot           SnapshotConfig `yaml:"snapshot"`              // Snapshot bootstrap configuration
}

// SnapshotConfig configures historical snapshot download and import on startup.
type SnapshotConfig struct {
	// Enabled controls whether snapshot bootstrap runs on startup.
	Enabled bool `yaml:"enabled"`
	// IndexerURL is the HTTP base URL of the indexer serving snapshots.
	IndexerURL string `yaml:"indexer_url"`
	// HistoricalRanges specifies block ranges the host needs for bootstrap.
	HistoricalRanges []BlockRange `yaml:"historical_ranges"`
}

// BlockRange represents an inclusive block number range.
type BlockRange struct {
	Start int64 `yaml:"start"`
	End   int64 `yaml:"end"`
}

// LoadConfig loads configuration from a YAML file.
func LoadConfig(path string) (*Config, error) {
	// Load YAML config
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	if cfg.Chains, err = loadChains(data); err != nil {
		return nil, err
	}
	if err := CheckChainSettings(&cfg); err != nil {
		return nil, err
	}

	// Apply environment variable overrides
	if v := os.Getenv("START_HEIGHT"); v != "" {
		height, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid START_HEIGHT value %q: %w", v, err)
		}
		cfg.Shinzo.StartHeight = height
	}

	if v := os.Getenv("BOOTSTRAP_PEERS"); v != "" {
		cfg.DefraDB.P2P.BootstrapPeers = strings.Split(v, ",")
	}

	if v := os.Getenv("DEFRADB_P2P_PINC_HUBS"); v != "" {
		cfg.DefraDB.P2P.PincHubs = strings.Split(v, ",")
	}

	// libp2p resource-manager limits. These use the same DEFRADB_P2P_* names the generator
	// reads, so a deployment sets one variable per limit and both roles honour it.
	if n, ok, err := envPositiveInt("DEFRADB_P2P_RESOURCE_MEMORY_MIB"); err != nil {
		return nil, err
	} else if ok {
		cfg.DefraDB.P2P.ResourceMemoryMiB = n
	}

	if n, ok, err := envPositiveInt("DEFRADB_P2P_RESOURCE_FILE_DESCRIPTORS"); err != nil {
		return nil, err
	} else if ok {
		cfg.DefraDB.P2P.ResourceFileDescriptors = n
	}

	if n, ok, err := envPositiveInt("DEFRADB_P2P_MAX_STREAMS_PER_PEER"); err != nil {
		return nil, err
	} else if ok {
		cfg.DefraDB.P2P.MaxStreamsPerPeer = n
	}

	// DEFRA_URL overrides defradb.url at runtime, so deployment artifacts
	// can pick a different bind address (e.g. 0.0.0.0:9181 instead of the
	// loopback-only default) without editing the YAML.
	if v := os.Getenv("DEFRA_URL"); v != "" {
		cfg.DefraDB.URL = v
	}

	if v := os.Getenv("INDEXER_SCHEMA_ENDPOINT"); v != "" {
		cfg.Schema.IndexerSchemaEndpoint = v
	}

	if v := os.Getenv("INDEXER_SCHEMA_ENDPOINT_AUTH_TOKEN"); v != "" {
		cfg.Schema.AuthToken = v
	}
	if cfg.Schema.IndexerSchemaEndpoint == "" {
		cfg.Schema.IndexerSchemaEndpoint = DefaultIndexerSchemaEndpoint
	}
	switch {
	case cfg.Schema.HTTPClientTimeoutSecs < 0:
		return nil, fmt.Errorf("%w: got %d", ErrNegativeSchemaTimeout, cfg.Schema.HTTPClientTimeoutSecs)
	case cfg.Schema.HTTPClientTimeoutSecs > MaxSchemaHTTPClientTimeout:
		return nil, fmt.Errorf("%w: got %d", ErrExcessiveSchemaTimeout, cfg.Schema.HTTPClientTimeoutSecs)
	case cfg.Schema.HTTPClientTimeoutSecs == 0:
		cfg.Schema.HTTPClientTimeoutSecs = DefaultSchemaHTTPClientTimeout
	}

	if err := checkPincHubs(cfg.DefraDB.P2P); err != nil {
		return nil, err
	}

	if cfg.Pruner.Enabled && !cfg.Pruner.PruneHistory {
		return nil, ErrHistoryNotKept
	}

	return &cfg, nil
}

// CheckChainSettings refuses settings the configured chains cannot use. Snapshots need a host serving
// Ethereum mainnet alone: a snapshot does not name its chain, so another chain's host would import an
// Ethereum mainnet snapshot, and with snapshots enabled no chain is pruned, including chains the
// snapshot does not cover. The event filter's rules name one chain's collections and fields, so it
// needs a host serving one chain, and on a Tron chain each base58 contract address must decode.
// Neither works on a tokens-mode chain: snapshots hold full-mode tables, and the filter's rules name
// them. cfg must list at least one chain.
func CheckChainSettings(cfg *Config) error {
	if cfg.HostConfig.Snapshot.Enabled {
		if len(cfg.Chains) > 1 {
			return fmt.Errorf("%d chains: %w", len(cfg.Chains), ErrSnapshotChain)
		}
		if cfg.Chains[0].Prefix != chain.EthereumMainnet {
			return fmt.Errorf("%s: %w", cfg.Chains[0].Prefix, ErrSnapshotChain)
		}
		if cfg.Chains[0].Mode == chain.ModeTokens {
			return fmt.Errorf("%s: %w", cfg.Chains[0].Prefix, ErrSnapshotTokensMode)
		}
	}
	if cfg.Shinzo.EventFilter.Enabled {
		if len(cfg.Chains) > 1 {
			return fmt.Errorf("%d chains: %w", len(cfg.Chains), ErrEventFilterChains)
		}
		if cfg.Chains[0].Mode == chain.ModeTokens {
			return fmt.Errorf("%s: %w", cfg.Chains[0].Prefix, ErrEventFilterTokensMode)
		}
		if cfg.Chains[0].Collections().Tron() {
			for _, g := range cfg.Shinzo.EventFilter.Groups {
				for _, c := range g.Contracts {
					// A base58 Tron address starts with T; any other address is hex.
					if !strings.HasPrefix(c.Address, "T") {
						continue
					}
					if _, err := chain.TronAccount(c.Address); err != nil {
						return fmt.Errorf("event_filter group %q: %w", g.Name, err)
					}
				}
			}
		}
	}
	return nil
}

// loadChains reads and validates the chains key of the config file. A file without the key serves
// Ethereum mainnet; otherwise the key must list at least one chain. Keys the config does not
// define are ignored elsewhere in the file but rejected under chains, where a misspelled key would
// leave a chain misconfigured without an error.
func loadChains(data []byte) ([]chain.Config, error) {
	// The inline map takes every top-level key other than chains, so only chains is checked.
	var doc struct {
		Chains []chain.Config `yaml:"chains"`
		Other  map[string]any `yaml:",inline"`
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("failed to parse chains: %w", err)
	}

	chains := doc.Chains
	if chains == nil {
		chains = []chain.Config{{Prefix: chain.EthereumMainnet}}
	}
	if err := chain.Validate(chains); err != nil {
		return nil, fmt.Errorf("invalid chains: %w", err)
	}
	if len(chains) == 0 {
		return nil, ErrNoChains
	}
	return chains, nil
}

// ToInternalConfig converts the host config to the pkg/defradb internal config
// shape consumed by StartDefraInstance and signer helpers.
func (c *Config) ToInternalConfig() *defradb.Config {
	if c == nil {
		return nil
	}

	return &defradb.Config{
		DefraDB: defradb.DefraDBConfig{
			URL:           c.DefraDB.URL,
			KeyringSecret: c.DefraDB.KeyringSecret,
			P2P: defradb.DefraP2PConfig{
				Enabled:             c.DefraDB.P2P.Enabled,
				BootstrapPeers:      []string{}, // Empty - peers added after ViewManager init
				ListenAddr:          c.DefraDB.P2P.ListenAddr,
				MaxRetries:          c.DefraDB.P2P.MaxRetries,
				RetryBaseDelayMs:    c.DefraDB.P2P.RetryBaseDelayMs,
				ReconnectIntervalMs: c.DefraDB.P2P.ReconnectIntervalMs,
				EnableAutoReconnect: c.DefraDB.P2P.EnableAutoReconnect,

				ResourceMemoryMiB:       c.DefraDB.P2P.ResourceMemoryMiB,
				ResourceFileDescriptors: c.DefraDB.P2P.ResourceFileDescriptors,
				MaxStreamsPerPeer:       c.DefraDB.P2P.MaxStreamsPerPeer,
				PincHubs:                c.DefraDB.P2P.PincHubs,
			},
			Store: defradb.DefraStoreConfig{
				Path:                    c.DefraDB.Store.Path,
				BlockCacheMB:            c.DefraDB.Store.BlockCacheMB,
				MemTableMB:              c.DefraDB.Store.MemTableMB,
				IndexCacheMB:            c.DefraDB.Store.IndexCacheMB,
				NumCompactors:           c.DefraDB.Store.NumCompactors,
				NumLevelZeroTables:      c.DefraDB.Store.NumLevelZeroTables,
				NumLevelZeroTablesStall: c.DefraDB.Store.NumLevelZeroTablesStall,
				ValueLogFileSizeMB:      c.DefraDB.Store.ValueLogFileSizeMB,
			},
		},
		Logger: defradb.LoggerConfig{
			Development: c.Logger.Development,
		},
	}
}

// ErrNonPositiveEnvValue is returned when an environment variable that must hold a
// positive integer is set to zero or a negative number.
var ErrNonPositiveEnvValue = fmt.Errorf("must be positive")

// envPositiveInt reads name as a positive integer, reporting whether it was set at all.
// It returns an error rather than silently ignoring a bad value: a mistyped resource limit
// would otherwise be replaced by a default an order of magnitude from what was intended,
// and the node would run with limits nobody chose.
func envPositiveInt(name string) (int, bool, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return 0, false, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, false, fmt.Errorf("invalid %s value %q: %w", name, raw, err)
	}
	if n <= 0 {
		return 0, false, fmt.Errorf("invalid %s value %q: %w", name, raw, ErrNonPositiveEnvValue)
	}
	return n, true, nil
}
