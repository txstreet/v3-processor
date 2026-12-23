# TxStreet V3 · processor

Go processor for live chain data, mempool reconciliation and statistics.

Monero Street shares one on-demand public ZeroMQ subscription across connected viewers. The relay subscribes to `json-minimal-txpool_add` using the [Monero notification format](https://github.com/monero-project/monero/blob/master/docs/ZMQ.md). No local daemon or libzmq is required. Set `TXSTREET_XMR_ZMQ` to a comma-separated list of publisher host:port pairs. Set it to an empty string to disable push. Custom RPC nodes disable default publishers unless explicitly configured. Public publishers come from [Gupax's remote node list](https://github.com/gupax-io/gupax/blob/v1.3.10/src/node.rs). They are unauthenticated and availability varies. Provisional arrivals have up to ten seconds of grace at reconciliation while the head is unchanged. Only RPC data populates confirmed blocks.

The relay also shares an on-demand mainnet snapshot across viewers. Set `TXSTREET_XMR_NODES` to a comma-separated list of daemon base URLs to override the public defaults. The relay waits three seconds between successful refreshes. Each refresh checks pool hashes and fetches missing transactions in batches. A transaction that enters and leaves between polls can be missed. An incomplete pool yields blocks only.

Use `GET /street/xmr` for a snapshot. On `/stream/xmr` send the text `0` over WebSocket, then send the decimal `at` cursor after each response. Replace state on a full snapshot. Apply additions and removals only when `base` matches the previous cursor. Request a fresh snapshot on mismatch. A null pending list signals unavailable data. An empty list means an observed empty pool.

Use Go 1.26 or newer. Run `go run .` here and check http://127.0.0.1:5183/processor/health after startup. SQLite state and daily backups live under data. No API key is required. Optional PUBLICNODE_API_KEY and PUDDLE_API_KEY belong only in the server environment. TXSTREET_WEB_ORIGIN accepts one frontend origin or a comma-separated list of exact origins for HTTP and WebSockets. Omit trailing slashes.

Run `go test -race ./...` and `go vet ./...`. The optional peerprobe has its own module. Check changes to the wire format against [v3-protocol](https://github.com/txstreet/v3-protocol). The embedded contracts.json comes from v3-registry. Use `go run . backup FILE` then `go run . verify FILE` for a new snapshot.

### Private operations metrics

With the processor store enabled, TXSTREET_METRICS=1 binds a separate JSON endpoint on 127.0.0.1:9186/metrics for the v3-infra dashboard. Keep it off the public proxy. Counts reset on process restart. WebSocket opens include reconnects and HTTP requests include upgrades. Provider events measure observed arrivals and receipts, including overlap. HTTP timings end at response headers. The public protocol remains unchanged.

### Bitcoin recovery

One shared mempool.space socket keeps reading while an independent HTTP request downloads the complete ID list with a 30-second timeout. The relay reconciles concurrent arrivals, removals and mined IDs before releasing the first priced rows. It repeats the audit every five minutes. An audit failure retries after 30 seconds while the sequenced feed continues. A sequence gap requires a new baseline.

On disconnect, the relay advances the cursor and marks the last inventory as a snapshot (`stream` omitted or false). It expires 45 seconds after the last update. A new block can still remove confirmed rows. During sustained outages, a successful HTTP refresh can extend coverage using only previously priced IDs that still appear in the fresh inventory. This fallback cannot price new arrivals. The collector excludes these snapshots from live pool statistics. When both sources fail, the relay stops serving expired data. Browsers may independently show their last view as reconnecting.

The first retry waits one second and successive delays double up to 20 seconds. No additional provider, key, storage or protocol change is required. To exercise two real connections without starting a server, run `TXSTREET_TEST_BTC=1 go test -run '^TestLiveBitcoinRecovery$' -count=1 -v`. This opt-in test contacts mempool.space, disconnects after a live delta and verifies recovery with the same cache.

### Shared responses

Each chain shares serialized and gzip-encoded latest blocks across readers of the same head. Ethereum's gas history has its own response. Conditional GETs still use the quoted block ID. Address data and cursor-specific changes stay separate. A full ETH or BTC pool fallback can reuse the same generation across HTTP and WebSocket readers, including compression when negotiated. A new cursor, inventory, head, stream state or nonce-check count invalidates reuse. Encoding runs outside the inventory lock. No extra service or configuration is required.

### Live reviewed projects

GET /registry/1/reviewed returns the chain 1 review and a revision ETag. The observed route includes X-Registry-Revision even on 304. The merged token list retains its own refresh interval. The processor checks the file on registry requests at most once per second. The default file is /etc/txstreet-registry.json. TXSTREET_REGISTRY overrides the read path for development. Read-only service deployments need no new permissions.

The privileged offline command txstreet-relay install-review reads one JSON request on stdin with base (current revision) and release (full reviewed document), or base and rollback set to true. It targets only the default file. A lock serializes writers. The previous snapshot is saved alongside the file before replacement. Rollbacks get a new revision. Never expose this command through HTTP.

The private metrics endpoint includes per-provider timing over the linked coverage window. Only observations in the 15 minutes strictly before the block timestamp qualify. Each source reports sole observations, shared observations, outright first arrivals and summed milliseconds behind the first arrival for shared transactions. Divide lag by the shared count for the mean. Tied arrivals do not earn an outright win. The public wire format is unchanged.

Existing account audits reserve up to half their rotating slots for long sender sequences missing the confirmed next nonce. The remaining slots still rotate by age. A recheck can advance a stale account floor, but never manufactures a missing transaction or makes a gap eligible without canonical evidence.

When an Ethereum snapshot creates a backlog, senders with a waiting bid outside the current primary snapshot get up to three quarters of the batch first. The rest goes to the oldest remaining senders, including snapshot accounts. A sender with several bids uses one check. The normal limit stays at 32 accounts per second and the recovery limit at 16. This changes check order only. All unknown senders still need a canonical nonce before publication.

### Ethereum HTTP recovery

The relay uses the optional PublicNode credential for HTTPS and WebSockets.
Only PublicNode receives that credential. An HTTP rejection (401–403) pauses
requests for five minutes. A 429 pauses requests for at least a minute.
Longer Retry-After values take precedence. One request probes recovery.
The private provider metrics expose RetryAt as Unix seconds, zero when healthy.

Flashbots backs up Ethereum head, block, receipt and canonical sender reads.
During failover, sender verification slows to five per five seconds. Unchecked
senders wait for verification. The relay caps backup reads at 550 per rolling
five minutes and reserves the final 50 for non-batch requests. See the
[provider limits](https://docs.flashbots.net/flashbots-protect/ratelimiting).
This does not replace the pending streams or supply a txpool snapshot.
If both paths fail, the normal head freshness checks still stop publication.

Monero explorer records use `GET /street/xmr/tx/{hash}` and `GET /street/xmr/block/{hash}`. Both take lowercase 64-digit public hashes. A pending result includes the current pool for forecasting. A confirmed result contains the containing block, null pending and the observed tip height. The weight limit belongs to the current tip. Older blocks have no reported historical limit. When the record is outside the snapshot the relay queries configured mainnet nodes by public hash. Lookups require available block data and decodable RingCT fees. Miner transactions and pre-RingCT history are outside this view. Never supply wallet keys or addresses.

### Bitcoin Cash

The BCH street uses the Chaingraph GraphQL endpoint at https://gql.chaingraph.pat.mn/v1/graphql. Set `TXSTREET_BCH_GRAPH` to select a compatible instance exposing the `graph-mainnet` node. Confirm capacity and usage terms before public deployment.

The relay shares a 10-second pending snapshot and a 12-second block cache across viewers. The pool represents one node. A count mismatch, duplicate, invalid row or pool above the 10,000-row query limit makes the snapshot unavailable. Block and transaction lookups use the same provider. Address history and persisted chart series are unavailable. The street uses serialized bytes, sat/B and a 32 MB forecast reference. The actual block limit is adaptive. Pending rows include parent IDs only for dependencies observed in the same snapshot.

[Kepler-22b](https://www.kepler22b.xyz/) takes one doorway for transactions funding or spending a known game contract, including pack payments to its treasury. A spend can also reveal a matching maintenance leader, atomic pack or badge program after a validator rotation. New addresses need registration for receipt-only detection or independent follower spends. The public contract pins and compiled body hashes live in `bch_kepler.go`.

For Guanaco pool spends, Kepler chat and Cash Account registrations, the additional signal is a token-free payment to Kepler's maintenance address within the supported quote range (546 to 100,000 satoshis). The relay does not fetch a fiat price. A swap through the game keeps its Guanaco input label in transaction details. The doorway is a heuristic, not proof of the initiating website. A resource transfer or payment to the maintenance address alone is insufficient.

Otherwise the first recognized P2SH32 spend in input order determines the primary doorway. The relay matches the committed redeem program against Cauldron, Guanaco v1 and AnyHedge v0.12. These matches include withdrawals and redemptions. New pools with no revealed program and unsupported versions may be unclassified. Next come the ParyonUSD, [Moria v2](https://docs.moria.money/technical/deployment/), retired MUSD v1 and Delphi oracle categories on either side, other CashTokens, CashFusion, SLP or Memo markers, generic OP_RETURN and finally unclassified transfers. Markers do not establish wallet identity or token validity.

`GET /bch/tx/{id}` adds ordered vin and vout, output spends observed by the node, scripts, version, locktime and one-based block position when confirmed. Individual input protocols and token categories remain available even when the primary doorway differs. CashToken quantities are raw decimal strings. Reviewed categories include asset names and decimal precision for display. NFT commitments are hex. CashAddr strings identify standard locking scripts, which cannot reveal the original payment address variant. The relay checks input and output totals against fees for non-coinbase lookups.

### Optional TxCity pending lists

The per-network selector uses `/city/btc`, `/city/ltc`, `/city/bch` and `/city/xmr` on demand. Ethereum keeps its existing `/pool/eth?source=txcity` path. Each list is a limited provider view. Counts refer to returned rows and transfer totals can be rounded. The Bitcoin-family lists do not carry full transaction scripts or dependency graphs. Use the regular transaction lookup to inspect individual records. Confirmed blocks still use the primary provider. Switching sources replaces the pending view and does not merge inventories.
