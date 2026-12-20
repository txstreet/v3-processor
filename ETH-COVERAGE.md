# Ethereum pending coverage

See [current reconciliation and validation](MEMPOOL.md). The default is a combined, nonce-checked inventory. TxCity is an independent, explicitly limited option.

## Mainnet peer experiment

Run [the optional peer listener](README.md#try-the-ethereum-peer-listener) alongside the processor. It measures an independent source without changing inventory. One two-minute trial had four handshakes and zero signed transactions. A three-minute trial delivered 5,929 distinct signed bodies and used about 3 MiB of peer TCP payload. Across 12 comparable blocks it added two early bodies over the provider sockets, measured from startup. On shared transactions its median receipt was 242 ms later.

A subsequent two-minute trial included a 15-minute provider lookback to avoid crediting old announcements at startup. One peer delivered 2,896 distinct signed bodies. Across seven comparable blocks with 1,781 transactions, the provider sockets saw 806 early, the peer delivered 764 early, and all 764 overlapped. Median peer receipt was 442 ms later. Keep this opt-in. Short runs do not predict other locations, peer sets or long-run traffic.

## Forecast and feed check at heights 26,674,258–26,674,263

The local processor served 82 consecutive one-second pool and head samples with TxCity enabled. Excluding startup, 756 of the 1,445 included hashes appeared in a sampled pool before their block timestamps. All 756 reached the first projected block at least once during the run. This measures visibility at any time before inclusion, not accuracy of the last forecast.

The raw journal saw 887 via PublicNode and 890 across both streams by those cutoffs. Of the combined arrivals, 100 came in the last two seconds. Poll cadence and nonce checks can affect sampled visibility. The other 555 hashes lacked an early arrival in either socket log. The logs cannot distinguish private submissions from propagation delays or incomplete feeds.

## Earlier experiments

## What the local browser could see

A cold local relay probe made 111 successful inventory reads over roughly 105 seconds, polling about every 900 ms plus request time. After excluding the partial first block, it compared observed hashes to the next eight consecutive blocks, 26,665,707 through 26,665,714.

| Observation cutoff | Matches out of 2,065 included transactions |
| --- | --- |
| Before the block timestamp | 901 (43.6%) |
| By the poll detecting the block | 966 (46.8%) |

The second count can include late arrivals. Clock differences, polling gaps and cold startup affect the first. Neither measures the size of a global pool. [Flashbots Protect](https://docs.flashbots.net/flashbots-protect/overview) also permits private submission. Call an unseen transaction “first seen in block” because absence alone cannot establish why it was missed.

## Candidate sources

Three paired txpool_content requests to PublicNode and [Tatum Ethereum RPC](https://docs.tatum.io/reference/rpc-ethereum-jsonrpc) returned these pending hash counts. Requests were close in time but could see different heads.

| PublicNode | Tatum | Tatum only | PublicNode only |
| --- | --- | --- | --- |
| 63 | 355 | 294 | 2 |
| 27 | 2,334 | 2,308 | 1 |
| 62 | 2,388 | 2,328 | 2 |

PublicNode reported 19,305–19,962 queued entries versus 88–494 on Tatum. In a separate check at block 26,665,722, only 693 of 2,297 additional Tatum rows met the current base fee of 76,164,506 wei. Nonce gaps and replacements can further reduce eligibility. A subsequent head request failed. Keep PublicNode active while evaluating Tatum independently.

- [dRPC](https://drpc.org/docs/ethereum-api) returned hashes despite requesting full transactions. The free subscription hit a limit after 229 distinct hashes. It added 0, 0 and 10 hashes over the simultaneous PublicNode socket across three partially covered blocks. At [20 CU per notification and $0.30 per million CU](https://drpc.org/docs/pricing/compute-units), 10 notifications per second for 30 days would cost about $156 before lookups.
- [Alchemy](https://www.alchemy.com/docs/reference/alchemy-pendingtransactions) offers full pending events with [volume-based costs](https://www.alchemy.com/docs/reference/compute-unit-costs). [QuickNode](https://www.quicknode.com/docs/ethereum/txpool_content) documents snapshots. Check plan access and measured traffic first. [bloXroute](https://bloxroute.com/pricing/) exceeds the target budget.
- [Flashbots Mempool Dumpster](https://github.com/flashbots/mempool-dumpster) provides historical observations for retrospective comparison. [MEV-Share](https://docs.flashbots.net/flashbots-mev-share/searchers/getting-started) can provide selective hints without enough detail for a full passenger.

## Decision test

After checking quotas, cost and redistribution terms, compare both sources for 24 hours without changing the public feed. Track first-seen time by source and hash, head alignment, gaps, bytes and errors. Measure extra confirmed hashes seen before block time per hour and cost per additional match. Preserve provenance, reconcile replacements and mined transactions, and keep queued or underpriced entries off projected buses. Only enable a combined feed with validated inventories and reliable recovery. Fall back to blocks only when no complete source inventory is available.

## Puddle trial

The local journal from processor startup through the timestamp of Ethereum block 26,674,419 contained 4,630 distinct Puddle hashes, 1,789 from PublicNode and 1,771 from TxCity. Puddle had 2,865 hashes unseen on the other two sockets in that interval. Of those, 103 appeared as new inventory observations in the periodic SQLite samples. Snapshot sources may also have supplied them. Missing from samples does not imply invalidity or eviction.

For blocks 26,674,407–26,674,419, count each included hash only if first received strictly before its block timestamp. Across 3,055 inclusions PublicNode saw 1,567, TxCity 1,549 and Puddle 1,556. The union was 1,570. All 1,556 Puddle matches were shared. Puddle beat the fastest other socket on 36 of those, with a median lag of 92 ms across the shared set. These results are one short cold start on one machine. They do not measure global propagation, eventual inclusion of the extra hashes or availability during an outage.

Run `CHECK_PUDDLE=1 go test -run TestPuddleLive -v .` from relay with the normal processor stopped to check decoding on a separate test connection. Use `go run . coverage` for the rolling journal summary without opening new provider connections.
