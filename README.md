# TxStreet V3 · processor

Go processor for live chain data, mempool reconciliation and statistics.

Use Go 1.26 or newer. Run `go run .` here and check http://127.0.0.1:5183/processor/health after startup. SQLite state and daily backups live under data. No API key is required. Optional PUBLICNODE_API_KEY and PUDDLE_API_KEY belong only in the server environment. TXSTREET_WEB_ORIGIN sets the allowed frontend origin.

Run `go test -race ./...` and `go vet ./...`. The optional peerprobe has its own module. Check changes to the wire format against [v3-protocol](https://github.com/txstreet/v3-protocol). The embedded contracts.json comes from v3-registry. Use `go run . backup FILE` then `go run . verify FILE` for a new snapshot.
