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

## Matched local check at heights 26,682,599–26,682,624

One Mac relay collected PublicNode and TxCity arrivals with Puddle disabled. Two independent HTTP delta readers ran the same default frontend forecast against the same 26 consecutive blocks. Each used its last completed sample strictly before the child timestamp with the correct parent. These are local sampling intervals, not end-to-end browser measurements.

| Target pause | Predictions | Matches | Confirmed hashes in sampled pool | All confirmations |
| --- | ---: | ---: | ---: | ---: |
| 2,200 ms | 3,232 | 2,811 | 2,812 | 6,065 |
| 400 ms | 3,464 | 3,021 | 3,022 | 6,065 |

The socket journal saw 3,120 included hashes in the 15 minutes before their block timestamps. Of the 99 early observations missed by the faster forecast, 97 arrived during the last second, including 46 after the final sample. The remaining 2,945 confirmations had no early observation in these two streams. The sample cannot identify private routing. Keep the default packing rules and canonical nonce checks. Measure the incremental early hashes from any new feed before paying for it.

Separately, a local replay compared the old and new Go sender selectors. It used the first PublicNode observation per hash in the 312 seconds ending at the last block and a synthetic snapshot backlog at startup. The simulation started with no account cache, one batch per second starting 500 ms in, 32 slots, 150 ms modeled response time and no failed reads. It counted how many of the 3,048 early PublicNode inclusions could have a sender checked before the block. It did not simulate transaction execution or predict actual confirmations.

| Starting snapshot senders | Oldest first | Live priority | Account checks per version |
| --- | ---: | ---: | ---: |
| 0 | 2,981 | 2,981 | 2,074 |
| 320 | 2,976 | 2,981 | 2,394 |
| 1,024 | 2,821 | 2,981 | 3,098 |

The change protects live arrivals during backlog recovery. Normal uncongested batches gave identical results. The dashboard cadence change and this scheduler test measure different effects.

### Following misses through later blocks

The 443 misses above included repeated predictions of the same hash. Tracking each forecast for two more linked blocks yielded 373 matches one block later, 62 two blocks later and eight outstanding at that cutoff. Counting each distinct hash only from its first miss gave 379 hashes. Of those, 311 landed one block later, 62 two later and one 34 later. Two had recorded replacements that confirmed and three remained unresolved through height 26,682,663. This distinction matters when considering age-based pruning.

In a separate local run over 41 linked blocks (26,682,628–26,682,668), 4,146 of 4,736 predictions landed in the targeted block. Of 9,394 confirmations, 4,150 were present in the sampled pool. The journal saw 4,281 hashes early, 432 at or after the block timestamp and no socket observation for 4,681 by analysis time. These runs used different traffic and cannot establish a causal change in precision.
