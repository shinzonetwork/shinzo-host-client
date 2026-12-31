sudo tee ~/config.yaml <<'EOF'
defradb:
  url: "localhost:9181"
  keyring_secret: "pingpong"
  p2p:
    enabled: true
    listen_addr: "/ip4/0.0.0.0/tcp/9171"
    max_retries: 5                  # Number of connection attempts before marking peer as failed
    retry_base_delay_ms: 1000       # Base delay for exponential backoff (1s, 2s, 4s, 8s, 16s)
    reconnect_interval_ms: 60000    # Check for disconnected peers every 60 seconds
    enable_auto_reconnect: true     # Automatically reconnect to failed/disconnected peers
    # Explicit libp2p resource-manager limits. Without these libp2p autoscales from the
    # memory the process can see, which in a container is the machine's and not the
    # cgroup's, and peers start resetting streams with StreamResourceLimitExceeded (4098).
    # Sized for a 16GB node. Invariant: resource_memory_mib < GOMEMLIMIT < the memory limit.
    #
    # Resolved limits vs. the autoscaled ones these replace (autoscale @16GiB in brackets):
    #   streams inbound per peer 5376 [2304]   system memory 10368MiB [16512MiB, over the limit]
    #   inbound conns             704 [1088]   fds              8192 [1024]
    # The remaining ~4GiB under GOMEMLIMIT is for badger and the host's own work.
    #
    # These knobs scale the per-peer, per-protocol and system scopes only. The per-stream
    # (16MiB), per-protocol-per-peer (16MiB) and per-connection (32MiB) memory ceilings are
    # constant at every budget and cannot be raised from here.
    resource_memory_mib: 10240
    resource_file_descriptors: 8192  # Must be <= the process ulimit -n
    max_streams_per_peer: 4096       # Per direction. Must exceed 256, the unscaled base, or it is a no-op.
  store:
    path: "./.defra"
    # Badger memory configuration
    block_cache_mb: 512  # Block cache size
    memtable_mb: 64      # Memtable size
    index_cache_mb: 256   # Index cache size
    # Badger compaction configuration
    num_compactors: 4              # Number of compaction workers
    # num_level_zero_tables: 20      # L0 tables before compaction starts
    # num_level_zero_tables_stall: 40  # L0 tables that trigger write stalls
    # Badger value log configuration
    value_log_file_size_mb: 128     # Size of each vlog file (smaller = faster GC)
# The chain this host serves. Its schema comes from its generators, tried in order, and the host
# dials each generator's peer.
chains:
  - prefix: Ethereum__Mainnet
    generators:
      - url: https://generator01.infra.shinzo.network:8445
        peer: /dns4/generator01.infra.shinzo.network/tcp/9174/p2p/12D3KooWJETBXv7t15hXHM6Y5V58wPnm5y7iY41LU2PbCY9xDNBt
      - url: https://generator02.infra.shinzo.network:8445
        peer: /dns4/generator02.infra.shinzo.network/tcp/9175/p2p/12D3KooWGw272Ddu6NZXzSqAdwwwMWmwiJPNMarXeNXkHz5SgWEK
      - url: https://generator03.infra.shinzo.network:8445
        peer: /dns4/generator03.infra.shinzo.network/tcp/9176/p2p/12D3KooWApLHuCqjGhRaRiYcQw7E4cMQKpQjsS11rT795fjkiCDV
      - url: https://generator04.infra.shinzo.network:8445
        peer: /dns4/generator04.infra.shinzo.network/tcp/9177/p2p/12D3KooWP7Dy4QevtXX64po3L1MG1Je5m5Dmj81CArTfs76TuPxj
shinzo:
  minimum_attestations: 1
  start_height: 0 # Indexer auto-detects from chain tip
  hub_base_url: testnet.shinzo.network
  # P2P Control Settings
  wait_for_gaps: true         # Wait for gap processing before starting P2P
  max_gap_size: 1000          # Skip P2P if gap is larger than this
  # View Management Settings
  view_inactivity_timeout: "24h"  # Stop updating views after 24h of no access
  view_cleanup_interval: "1h"     # Check for inactive views every hour
  view_worker_count: 20            # Workers for batch lens transformations
  view_queue_size: 5000           # Queue size for batch processing jobs
  batch_processing_enabled: true     # Enable batch processing for efficiency
  batch_max_views_per_job: 50         # Split large batches to prevent memory issues
  batch_query_cache_size: 1000        # Cache query templates for reuse
  # Attestation Processing Settings, for each enabled chain
  doc_worker_count: 32
  doc_queue_size: 50000
  # Event Replication Filter
  # Controls which P2P documents the host stores. Blocks are checked only
  # against block_range; BlockSignatures and SnapshotSignatures always pass.
  # Only on a host serving one chain.
  event_filter:
    enabled: false                 # Set to false to accept all documents (no filtering)
    # Mode: "allowlist" (default) - only accept documents matching a group.
    #        "blocklist"          - accept everything EXCEPT documents matching a group.
    mode: "allowlist"
    # When true, a contract filter with types: ["transaction"] also applies to
    # logs and access-list entries from the same address. Set to false for
    # strict per-type matching only.
    cascade_filters: true
    # Optional block range gate (omit to accept all blocks):
    # block_range:
    #   min_block: 20000000
    #   max_block: 0              # 0 = no upper limit
    #
    # Filter groups - each group bundles related contracts and topics.
    # In allowlist mode a document must match at least one enabled group.
    # In blocklist mode a document is rejected if it matches any enabled group.
    groups:
      - name: "uniswap-v3"       # Human-readable label (for logs)
        enabled: false             # Set to false to disable this group without removing it
        # Contract filters - match documents by on-chain address.
        # "types" controls which collection types this address applies to:
        #   "transaction" - matches tx.to field
        #   "log"         - matches log.address field
        #   "accessListEntry" - matches accessListEntry.address field
        # Multiple types can be combined: ["transaction", "log"]
        contracts:
          - name: "Uniswap V3 Router 2"
            address: "0x68b3465833fb72A70ecDF485E0e4C7bD8665Fc45"
            types: ["transaction", "log"]
        # Topic filters - match logs by event signature (topic0).
        # topic0 is required; topic1-3 are optional (omit = wildcard).
        topics:
          - name: "Swap"
            topic0: "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
            # topic1: "0x..."    # Optional: filter by indexed param 1
            # topic2: "0x..."    # Optional: filter by indexed param 2
            # topic3: "0x..."    # Optional: filter by indexed param 3
      - name: "stablecoins"
        enabled: false
        contracts:
          - name: "USDT"
            address: "0xdAC17F958D2ee523a2206206994597C13D831ec7"
            types: ["log"]
          - name: "USDC"
            address: "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"
            types: ["log"]
        topics:
          - name: "Transfer"
            topic0: "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
pruner:
  enabled: true             # Set to true to enable automatic pruning
  max_blocks: 1000         # Newest block heights kept; documents at older heights are deleted
  interval_seconds: 30      # How often to check and prune
  prune_history: true       # true: each prune also deletes the removed docs' block history (walks their DAG, slower per prune); false keeps it, so the blockstore only grows.
  max_docs_per_cycle: 50000 # Documents removed per cycle. Must exceed the arrival rate over one interval.
# chains lists the chains this host serves, one or more. Without it the host serves Ethereum
# mainnet with the built-in schema. A chain's schema comes from its generators, tried in order. A
# chain dropped from the list is unsubscribed at the next start; its data stays until the store is
# wiped.
# chains:
#   - prefix: Ethereum__Mainnet
#     max_blocks: 1000  # Optional; overrides pruner.max_blocks for this chain
#     mode: tokens  # Optional; "full" (default) or "tokens": block headers and the signed evidence for the assets only
#     # Required in tokens mode, refused in full mode:
#     caip2: eip155:1  # The chain's CAIP-2 ID
#     signers: [<generator key>, <generator key>]  # The generators whose attestations count, as compressed secp256k1 keys in lower-case hex
#     required: 2  # How many of the signers must agree on a block
#     assets:
#       - { id: 8d0d000ee44948fc98c9b98a4fa4921476f08b0d, supply_slot: "0x35" }  # Contract address and the storage slot of its total supply
#     start: { block: <height>, hash: <0x block hash> }  # The first block verified; its hash in lower-case hex
#     generators:
#       - url: http://35.254.135.221:8080
#         peer: /ip4/35.254.135.221/tcp/9171/p2p/12D3KooWDUdHSCXBM5Wb7te6ZdWMgqddw7tJ7npWSzXK5tQgBsbT
schema:
  indexer_schema_endpoint: /api/v1/schema
  http_client_timeout_secs: 30
  # ⚠ auth_token is NOT configurable in this file (the field uses yaml:"-").
  # You MUST set the token via the INDEXER_SCHEMA_ENDPOINT_AUTH_TOKEN environment variable.
  # Example: INDEXER_SCHEMA_ENDPOINT_AUTH_TOKEN=my-secret-token
logger:
  development: true
  level: "info"
host:
  lens_registry_path: "./.defra/lens"
  health_server_port: 8080
  open_browser_on_start: false
  # Snapshot Bootstrap - download historical data from an indexer on first startup. Only on a
  # host serving Ethereum mainnet alone.
  # Import runs only with enabled: true and indexer_url set to an indexer that serves snapshots.
  snapshot:
    enabled: false
    historical_ranges:
      - start: 24528700
        end: 24528999
  # Tokens-mode reads (POST /api/v1/state on eip155 chains, POST /api/v1/balances on tron chains)
  # get a listener of their own, started only when the SHINZO_STATE_ADDR environment variable is
  # set, for example 127.0.0.1:8390. It has no authentication and every read makes the chain's
  # generators call their nodes, so bind it to a private address.

EOF

sudo tee ~/docker-compose.yml <<'EOF'
networks:
  shinzo-net:
    driver: bridge
    driver_opts:
      com.docker.network.driver.mtu: 1450

services:
  shinzo-host:
    image: ghcr.io/shinzonetwork/shinzo-host-client:multichain-latest
    user: "1001:1001" # update to match your user and group id.
    mem_limit: 16g
    mem_reservation: 13g
    restart: unless-stopped
    container_name: shinzo-host
    networks:
      - shinzo-net
    ports:
      - "9181:9181"  # DefraDB API (internal network access)
      - "9182:9182"  # GraphQL Playground
      - "9171:9171"  # P2P networking (still needs external access)
      - "8080:8080" # Health + status routes
    volumes:
      - /srv/data/defradb:/app/.defra
      - /srv/data/keys:/app/.defra/keys
      - /srv/data/lens:/app/.defra/lens
      - ./config.yaml:/app/config.yaml:ro
    environment:
      - DEFRA_URL=0.0.0.0:9181
      - GOMEMLIMIT=14GiB
      - LOG_LEVEL=info
      - LOG_SOURCE=false
      - LOG_STACKTRACE=false
      - ALLOWED_ORIGINS=https://*.shinzo.network
      - LIBP2P_TCP_REUSEPORT=false

      # Metrics (off unless OTEL_METRICS_EXPORTER is set)
      - OTEL_METRICS_EXPORTER=${OTEL_METRICS_EXPORTER:-}
      - OTEL_EXPORTER_OTLP_ENDPOINT=${OTEL_EXPORTER_OTLP_ENDPOINT:-}
      - OTEL_EXPORTER_OTLP_PROTOCOL=${OTEL_EXPORTER_OTLP_PROTOCOL:-}
      - OTEL_EXPORTER_OTLP_HEADERS=${OTEL_EXPORTER_OTLP_HEADERS:-}
      - OTEL_SERVICE_NAME=${OTEL_SERVICE_NAME:-}
      - OTEL_RESOURCE_ATTRIBUTES=${OTEL_RESOURCE_ATTRIBUTES:-}
    healthcheck:
      test: ["CMD", "wget", "--no-verbose", "--tries=1", "--spider", "http://localhost:8080/metrics"]
      interval: 15s
      timeout: 30s
      retries: 10
      start_period: 120s
    logging:
      driver: json-file
      options:
        max-size: "100m"
        max-file: "3"
EOF

