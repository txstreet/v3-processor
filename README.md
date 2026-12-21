# TxStreet V3 · processor

Go processor for live chain data, mempool reconciliation and statistics.

Use Go 1.26 or newer. Run `go run .` here and check http://127.0.0.1:5183/processor/health after startup. SQLite state and daily backups live under data. No API key is required. Optional PUBLICNODE_API_KEY and PUDDLE_API_KEY belong only in the server environment. TXSTREET_WEB_ORIGIN accepts one frontend origin or a comma-separated list of exact origins for HTTP and WebSockets. Omit trailing slashes.

Run `go test -race ./...` and `go vet ./...`. The optional peerprobe has its own module. Check changes to the wire format against [v3-protocol](https://github.com/txstreet/v3-protocol). The embedded contracts.json comes from v3-registry. Use `go run . backup FILE` then `go run . verify FILE` for a new snapshot.

### Private operations metrics

With the processor store enabled, TXSTREET_METRICS=1 binds a separate JSON endpoint on 127.0.0.1:9186/metrics for the v3-infra dashboard. Keep it off the public proxy. Counts reset on process restart. WebSocket opens include reconnects and HTTP requests include upgrades. Provider events measure observed arrivals and receipts, including overlap. HTTP timings end at response headers. The public protocol remains unchanged.

Bitcoin audits reconcile the five-minute ID snapshot into the existing delta stream. A failed audit retries after 30 seconds while the sequenced feed remains intact. A sequence gap still requires a new seed.

### Shared responses

Each chain shares serialized and gzip-encoded latest blocks across readers of the same head. Ethereum's gas history has its own response. Conditional GETs still use the quoted block ID. Address data and cursor-specific changes stay separate. A full ETH or BTC pool fallback can reuse the same generation across HTTP and WebSocket readers, including compression when negotiated. A new cursor, inventory, head, stream state or nonce-check count invalidates reuse. Encoding runs outside the inventory lock. No extra service or configuration is required.
