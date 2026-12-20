# Ethereum mempool audit

## What failed

The old relay removed exact sender/nonce pairs from blocks it saw. A height jump could skip a block. An account with confirmed nonce 15 could still have candidates at 8–14. A late notification or snapshot could also revive a transaction mined before the relay started. The browser independently checked recent hashes but took the smallest visible nonce as eligible for the first projected block.

In a local observation at height 26,672,089, a comparison with the tip and six predecessors found **1,175 of 6,547** entries with a consumed nonce and zero exact matching hashes in those seven blocks. This counts invalid candidates, including possible replacements. It does not identify 1,175 winning hashes. Both RPC providers returned block 26,672,019 for [one example](https://etherscan.io/tx/0x0cbbd8fe8bda08430f131f13e7dcda4b4511130528601f02e3fee6b00486d330).

## What v2 checked

Paths below are relative to the original processor and frontend repositories. The timings describe code paths, contingent on the corresponding services being active.

| Stage | Processor files | Behavior |
| --- | --- | --- |
| Arrival and recovery | `src/lib/node-wrappers/ETH/index.ts`, `src/entry/node-subscriber.ts` | Subscribe to pending hashes and block headers. Resolve transaction bodies. Check current height on a one-second loop when the database is enabled. |
| Ingestion | `src/methods/node-subscriber/` | Claim a hash with a one-minute Redis guard, delay 100 ms, check stored blocks, compare same-sender nonces, mark displaced hashes, store and publish new rows. The old single-account helper is commented out. |
| Account state | `src/methods/tx-processor/update-account-nonces.ts`, `check-same-nonce.ts`, `process-pending-transactions.ts` | Lowercase senders, use bulk account counts or individual reads and cache counts in Redis for an hour. The bulk path still requests all collected accounts. The second replacement path considers timestamp and max fee. |
| Confirmation | `src/methods/block-processor/`, `src/methods/tx-processor/process-confirmed-transactions.ts`, `check-block-confirmations.ts`, ETH worker `broadcastReadyBlocks.ts` | Link block transactions, fetch receipts, refresh account counts bypassing the cache, write block membership, check parents and retry blocked work. |
| Cleanup | `src/entry/scheduled-tasks.ts`, `src/lib/tasks/jobs/eth-remove-bad-txs.ts` | Every ten seconds alternate 150 oldest checks across all pending entries and 150 from the highest-priced 20,000. Recheck hashes, publish removals, request missing blocks. Treating a null response as dropped is unsafe with load-balanced public RPC. |
| Pending inventory | `src/lib/tasks2/containers/ETHPendingList.ts`, `jobs/ETH/workers/createPendingTransactionList.ts` | Merge events every second into a 50,000-entry collection. Sweep database flags every ten seconds. Write a binary list every two seconds. Recheck membership and sender counts for the ordered JSON export, capped at 3,000. |
| Wire format | `src/lib/utilities/functions/formatTransaction.ts`, `src/lib/websocket/redis/handlers/`, `socket-events/join-room.ts` | Send nonce n, account count an, replacement hashes dh, block hash bh and rounded native value tot. Publish tx, deleteTxs, and block events. The one-second mempoolInfo worker counts pending plus queued separately from the capped export. |

The frontend's `src/components/blocks.js` loads recent blocks and requests missing parents. In `street.js`, the normal and fast block paths remove confirmed passengers, including after hidden-tab recovery. The standard path checks up to 15 blocks after departure and repeats cleanup after 20 seconds. Socket deletions get a grace period. An ETH pending refresh is considered five seconds after processing when the previous list is over 90 seconds old. Bitcoin and Litecoin set the after-every-block flag.

In `utils/index.js` and `streets/ethereum.js`, the sender count advances with new evidence. A copy advances during packing. Fee caps, priority tips, estimated gas and nonce dependencies affect placement. Replacement events remove displaced passengers. The Vue transaction list, follow and detail views distinguish block membership, deletion and waiting on a nonce.

### Why v2 could look more complete

The ordinary live path in `txstreet/src/components/street.js` (around lines 682–740) reads the confirmed block's full transaction data. For previously unseen IDs it creates passengers and sends them directly to the departure. That behavior is independent of the pending export. A full departing bus cannot tell us what percentage was visible before the block. The ETH queue in `txstreet/src/components/streets/ethereum.js` also limits the visible waiting line. A shorter line can reflect that display limit.

The pending list and socket serve different purposes. A new connection gets the capped list, then receives ongoing changes. The 50,000-entry capacity in `ETHPendingList.ts` is a storage ceiling. The node's pending-plus-queued count comes from a separate call and includes work that cannot yet execute. Neither number is a target for filling the next projected block.

## Current v3 rules

1. A head notification wakes a shared canonical block reader. The fallback polls about every 2.2 seconds while active. Reject regressing heights. Walk parents by hash across jumps of up to 12 heights. A different branch or longer gap invalidates the account cache and inventory. An incomplete walk cannot commit half a branch.
2. Check unknown senders with batched eth_getTransactionCount reads pinned to a canonical block hash. Keep the highest confirmed count per sender on that branch. Reverted transactions also consume a nonce. Unknown arrivals wait for checks. Retire all lower nonces and update remaining candidates in the same edit sequence. No receipt is required for a consumed nonce.
3. Recheck older active accounts in rotation every ten seconds. The account budget is shared across viewers and sources, with up to 32 calls per batch and a one-second minimum between batches. Failed batches back off for eight seconds. A batch uses multiple RPC method calls and may cost multiple units. The primary snapshot and live socket stage unknown senders together. A stalled check no longer hides unrelated verified rows. The normal audit uses up to eight old senders per sweep and four spare slots for optional sources. Puddle can use up to two spare checks, prioritizing longer sequences and older senders. Remaining slots favor longer Tatum sequences and reserve space for compact TxCity observations when possible. During the 30-second recovery window after a failed batch it limits the main audit to 16 senders, including at most one optional sender. A stale head still suspends publication. Snapshot-only, live, consumed, conflicting and unverified counts must be interpreted at their respective timestamps.
4. Reconcile the browser's immutable delta base against recent inclusions, including transaction lookup results that arrive before the next block poll. Sort executable sender heads by effective tip and unlock only consecutive nonces. The same resulting inventory supplies seats, sidewalk, counts, searches and live inspectors. An opening snapshot is historical.
5. TxCity has a separate bounded inventory. Its v2-style list and socket events are translated in `relay/txcity.go`. Ignore an old list if its newest row is over two minutes old. Check live senders against canonical accounts before publishing. Removal events and replacement hashes suppress delayed re-additions. TxCity does not supply exact native amounts in its compact feed.
6. A changed `headId` in the ETH pool prompts the browser to refresh the block before applying the corresponding removals. On a direct child of the previous block, up to 24 transactions absent from the preceding pending inventory can animate into the departing bus within the existing sprite budget. Followed IDs and addresses take priority. The confirmed map includes all rows. The effect never writes to pending inventory, projections or arrival stats. A skipped block, source switch or disabled motion suppresses this transition.

## Live delivery audit at heights 26,674,331–26,674,335

An 82-second localhost test used the actual processor WebSocket and JavaScript inventory reducer, gas estimator and projection code. The test polled every 415 ms and skipped the opening partial window. It compared IDs seen before each block timestamp, allowing an ID to have been in any earlier forecast.

| Height | Confirmed | Seen in browser feed | Ever assigned | Ever in first forecast |
| --- | ---: | ---: | ---: | ---: |
| 26,674,331 | 147 | 111 | 111 | 111 |
| 26,674,332 | 297 | 124 | 124 | 116 |
| 26,674,333 | 560 | 302 | 302 | 294 |
| 26,674,334 | 384 | 182 | 182 | 182 |
| 26,674,335 | 116 | 39 | 39 | 39 |
| Total | 1,504 | 758 | 758 | 742 |

All 197 reads succeeded. Across 88,635 row observations including repeated IDs, none had a nonce below the floor derived from the blocks observed in that run. This is a consistency check, not proof of global coverage or final ordering. A separate Chrome smoke test saw three distinct heads and 65 packets.

The local arrival journal with a 15-minute startup lookback saw 900 included hashes before block time via PublicNode and 909 across both sockets. The browser started later and can receive older snapshot rows too. These are different observation windows and sets. The difference in counts cannot be attributed solely to nonce checks. During this test an average of 56 candidates per poll were waiting for primary account checks. Rate limits occurred. An earlier cold start showed 2,207 unchecked supplemental rows, while a later Tatum response contained just 84 pending entries. Comparing raw totals across those starts would misstate the improvement.

## Verification and limits

Run `npm run check:relay` for a live check of every advertised source against the last observed head. Run `npm test` and, in `relay/`, `go test -race ./...` for deterministic cases. For a longer check, retain the highest consumed nonce per sender from a linked series of blocks, then compare each subsequent full inventory against those counts and the included hashes. Reset on branch changes. In the local follow-up, 30 reads across heights 26,672,175–26,672,182 found zero overlaps with the observed history, including six initial predecessors. This is a short observation on a different time window.

No local node is required for these checks. A public feed can still miss private submissions, lag a new block, disagree on replacements, or retain dropped candidates until expiry. Same-nonce bids are compared by fee cap then priority cap. A missing transaction alone is not evidence of confirmation. The default inventory expires unrefreshed observations after 15 minutes on successful refresh. A dedicated RPC with reliable batch limits is the next option if public quotas prove insufficient. Validate sustained load and permission to redistribute third-party data before enabling it on a public deployment.
