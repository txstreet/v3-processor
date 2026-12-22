# TxStreet V3 · processor

Go processor for live chain data, mempool reconciliation and statistics.

Use Go 1.26 or newer. Run `go run .` here and check http://127.0.0.1:5183/processor/health after startup. SQLite state and daily backups live under data. No API key is required. Optional PUBLICNODE_API_KEY and PUDDLE_API_KEY belong only in the server environment. TXSTREET_WEB_ORIGIN accepts one frontend origin or a comma-separated list of exact origins for HTTP and WebSockets. Omit trailing slashes.

Run `go test -race ./...` and `go vet ./...`. The optional peerprobe has its own module. Check changes to the wire format against [v3-protocol](https://github.com/txstreet/v3-protocol). The embedded contracts.json comes from v3-registry. Use `go run . backup FILE` then `go run . verify FILE` for a new snapshot.

### Private operations metrics

With the processor store enabled, TXSTREET_METRICS=1 binds a separate JSON endpoint on 127.0.0.1:9186/metrics for the v3-infra dashboard. Keep it off the public proxy. Counts reset on process restart. WebSocket opens include reconnects and HTTP requests include upgrades. Provider events measure observed arrivals and receipts, including overlap. HTTP timings end at response headers. The public protocol remains unchanged.

Bitcoin audits reconcile the five-minute ID snapshot into the existing delta stream. A failed audit retries after 30 seconds while the sequenced feed remains intact. A sequence gap still requires a new seed.

### Shared responses

Each chain shares serialized and gzip-encoded latest blocks across readers of the same head. Ethereum's gas history has its own response. Conditional GETs still use the quoted block ID. Address data and cursor-specific changes stay separate. A full ETH or BTC pool fallback can reuse the same generation across HTTP and WebSocket readers, including compression when negotiated. A new cursor, inventory, head, stream state or nonce-check count invalidates reuse. Encoding runs outside the inventory lock. No extra service or configuration is required.

### Live reviewed projects

GET /registry/1/reviewed returns the chain 1 review and a revision ETag. The observed route includes X-Registry-Revision even on 304. The merged token list retains its own refresh interval. The processor checks the file on registry requests at most once per second. The default file is /etc/txstreet-registry.json. TXSTREET_REGISTRY overrides the read path for development. Read-only service deployments need no new permissions.

The privileged offline command txstreet-relay install-review reads one JSON request on stdin with base (current revision) and release (full reviewed document), or base and rollback set to true. It targets only the default file. A lock serializes writers. The previous snapshot is saved alongside the file before replacement. Rollbacks get a new revision. Never expose this command through HTTP.

The private metrics endpoint includes per-provider timing over the linked coverage window. Only observations in the 15 minutes strictly before the block timestamp qualify. Each source reports sole observations, shared observations, outright first arrivals and summed milliseconds behind the first arrival for shared transactions. Divide lag by the shared count for the mean. Tied arrivals do not earn an outright win. The public wire format is unchanged.

Existing account audits reserve up to half their rotating slots for long sender sequences missing the confirmed next nonce. The remaining slots still rotate by age. A recheck can advance a stale account floor, but never manufactures a missing transaction or makes a gap eligible without canonical evidence.

When an Ethereum snapshot creates a backlog, senders with a waiting bid outside the current primary snapshot get up to three quarters of the batch first. The rest goes to the oldest remaining senders, including snapshot accounts. A sender with several bids uses one check. The normal limit stays at 32 accounts per second and the recovery limit at 16. This changes check order only. All unknown senders still need a canonical nonce before publication.
