# Phase 3 core history

## Continuation checkpoint

The reviewed continuous-ingestion checkpoint is commit `8fdc738`. It is local. Earlier verification, including missed rates and spool exhaustion, remains in `target/phase-3-continuous`.

| Milestone | State |
| --- | --- |
| A and B | Mixed observations passed through the existing normalizer, state engine, journal and COPY path. Migration 0002 and the query index change use the separate synthetic history migration boundary. |
| C | The first passing core run verified epoch admission, stale fence rollback, a tombstone, unresolved and repaired gaps, and cross-chunk identity conflicts. |
| D through G | The isolated runs passed restart-safe cursors, scope and expiry checks, source revocation, retention invalidation, bounded reads, admission and deadline tests. |
| H | The final mixed oracle and timing run is `b268b8bc9ed24698a2d620d483772f48`. All core artifacts, failed attempts and the previous continuous benchmarks are preserved. |

## Historical contracts

- The service reuses canonical instrument, listing, source, calendar, specification and scale from the existing `SeriesKey`. Every normalized row also records the catalog generation, version, connection, sequence when available, clock evidence, trading date, exact price and quantity terms, optional currency and multiplier, quality and the scoped storage grant. Use a source sequence only when the source supplies an authoritative sequence scope. An epoch-local capture ordinal gives an unsequenced observation a replay identity without asserting source continuity.
- Version 0 trade receipts retain their serialized representation. Migration 0002 extends the synthetic history schema and backfills the submicrosecond remainder for legacy trades. Permanent IDs stay UUIDs. The raw hypertable keeps narrow typed trade fields and an ordered paging index. The original identity ledger keeps the exact, versioned observation body. The candle paging index uses a generated timeframe code and tombstone flag. The financial candle body remains intact.
- Each stream advances its visibility frontier in the same transaction as observation identity admission, receipts and producer checkpoint advancement. A retry of an already committed prefix has no visibility side effect. A conflicting body under the same source identity aborts the entire new batch, even across time chunks.
- Weekly, monthly, daily and intraday editions use intervals emitted by the existing analytics engine and calendar revision. The history reader preserves the intervals and edition metadata without deriving OHLC values in SQL. A replacement at an older interval requires an admitted backfill epoch and the last durable edition as its fence. Latest reads rank editions inside the cursor frontier before suppressing a tombstone. Full revision history includes the tombstone and superseded editions.
- The normal terminal gap covers its associated epoch. Synthetic trade repair requires a matching declared sequence range in the original terminal receipt and evidence of every sequence in a separately admitted backfill. An unknown loss or incomplete source stays unresolved. Quote image, status and current-depth snapshots supply no evidence of a missing trade. Analytics volume attribution gaps are independent quality records. The raw finance lane continues to admit observations when volume can only be assigned to a multi-candle span.

## Internal reader and admission

The version 1 reader takes a single canonical series, a half-open range of up to 31 days and a maximum of 1,000 rows. Raw reads select a class. Candle reads select a timeframe and a latest or complete edition view. Coverage and quality gaps have separate views. Point classes use the existing seven-day observation chunks, giving a theoretical maximum of six chunks for the time window. Candle reads use 90-day chunks, giving a maximum of two for the window. Empty pages explicitly represent absence in the requested range. Discovery returns scoped series and timeframes that have stored editions in that range.

Pages reserve at most 2 MiB of serialized response output. Raw keysets sort by the SQL timestamp, its stored nanosecond remainder and identity. Candle keysets sort from newest interval and edition. The signed cursor includes its own version, the full request, account, source scope, grant, stream, publication frontier, retention generation, ordering key and five-minute expiration. It remains usable after a service restart with the same key. Changing the key, grant, retention generation or request invalidates it. The reader repeats the grant check after reading and the retention check before release. A deployment that later removes history must update the generation atomically with its retention boundary.

The synthetic service has one history reader session and one independent read-only authority session. Both use try-lock admission. One application page has a two-second deadline. Statements have a 750 ms server timeout and 250 ms lock timeout. Dropping the request cancels the wait in Rust, with database work bounded by the server timer. Query SQL is parameterized and uses nonpersistent per-shape statements for time pruning. Reader restart after connection loss uses the same host-provisioned key.

The internal host supplies an authenticated account and an explicit list of permitted series and operations. `source.dataset_permission` supplies the current scoped allow decision through its effective and recorded ranges. Current scope and all relevant write grants are checked per database batch. Display, export, archive, backup and restore have separate grant codes and remain separate operations. The lower-level finite journal and unrestricted synthetic load utilities exist for isolated laboratory verification. No customer endpoint or authentication platform is exposed.

## Scope and outstanding qualification

Financial source and deployed edition rights, dedicated Linux workload qualification, physical disk and host-loss fault tests, off-host backup and restore, retention policy, RPO and RTO, and capacity allocation remain separate release gates. A licensed producer will also need an operational rule for an immediately revoked capture permission and already spooled data. The synthetic drain stopped without a committed receipt when raw-storage permission was revoked after capture. Separately authorized source corrections to original raw events, a production keyring and multi-reader deployment are outside the verified scope of this work package. The integrated chart fixture verified one- and five-second candles and a multi-timeframe discovery result. Calendar-aware higher-timeframe logic remains in the existing analytics engine. Its persisted multi-venue replay and long-period workload are unverified.

The mixed wire trial covered trades, quote images and snapshots, top of book, depth snapshots and changes, indexes, cumulative volume, open interest, session markers and instrument status. The record codec also represents reference prices, session statistics, venue and connection controls, and evidence-backed quality transitions. Each of those additional classes still needs a dedicated full-path wire oracle. The original trade payload and replay checks passed on the forward schema. A production-sized rehearsal upgrading populated history remains separate.

## Measured results

Windows 11 loopback on an AMD Ryzen 7 8845HS, PostgreSQL 18.7 with TimescaleDB 2.32.1 and synchronous commits. The matched fixture admitted 3,000 raw observations, including 749 exact trades, with 70 candle editions and 3,031 database-acknowledged frames across 89 reclaimed segments. The buffered producer ran with and without capture. Its p99 measured around the normalized market engine callback and handoff was 3.2 µs without capture and 12.7 µs with capture. The drain took 7.05 s, about 425 raw observations per drain-second. The whole producer, sync and drain sequence took 7.56 s, about 397 observations/s. The backlog peaked at 2.63 MiB. The test process peaked at 21.8 MiB working set and used 2.08 CPU seconds across the full core suite. The test process figures exclude PostgreSQL backends. This was a buffered workload with drain after capture. Concurrent reads and backlog failure were verified separately. It provides no sustainable-rate, endurance or server-memory claim.

The 176 mixed drain batches used at most 31 frames per batch. Median and p99 authority round trips were 0.54 and 0.97 ms. COPY measured 1.91 and 3.23 ms, global identity work 1.74 and 3.77 ms, and synchronous COMMIT 23.80 and 53.53 ms. These timings are client-observed stage durations. The previous paced trade-only 2,000/s report, the growing 5,000/s backlog and the higher-rate quota failures remain unchanged. No new result qualifies the original 100,000/s sustained or 500,000/s burst objective. [Continuous history](PHASE_3_CONTINUOUS.md)

Each chart sample returned 1,000 candles after five warmups, with 40 measured pages per run. The bounded plan pruned to one Timescale chunk and read through `history_candle_page`. The query uses the committed frontier and selects the winning edition before applying its tombstone. Server execution comes from a separate parameterized `EXPLAIN ANALYZE` and excludes planning, network transfer and Rust work. End-to-end Rust counts entitlement, receipt visibility, SQL, row decoding and page construction. It excludes client transport and display.

| Windows loopback run | Database p50 / p95 / p99 | Rust p50 / p95 / p99 |
| --- | ---: | ---: |
| Initial JSON predicates, `9e12c7cc` | 12.71 / 14.09 / 14.64 ms | 22.52 / 30.75 / 37.16 ms |
| Typed projection during concurrent build, `13431678` | 27.38 / 69.93 / 87.20 ms | 48.39 / 117.91 / 197.32 ms |
| Typed projection and bounded JSON charge, quiet repeat `b268b8bc` | 6.92 / 8.29 / 10.49 ms | 14.73 / 16.37 / 17.65 ms |

The quiet run crossed the Rust target of less than 20 ms and missed the independent server target of less than 10 ms. The contended repeat failed both targets. Each p99 is the upper order statistic of 40 measurements. Process load differed across runs, so the table does not isolate the effect of the index from the host environment. The final query retains bounded indexed traversal and avoids a second JSON encode for every returned row. A dedicated Linux mixed run with concurrent maintenance is the next performance gate.

## Physical layout costs

The quiet run used the current uncompressed rowstore configuration. These are allocated relation totals after the small, fresh fixture. They include page slack and exclude WAL, backups and temporary space.

| Relation | Allocated bytes | Index bytes |
| --- | ---: | ---: |
| Observation hypertable | 2,826,240 | 1,925,120 |
| Cross-chunk identity and exact payload | 5,709,824 | 679,936 |
| Candle editions | 3,547,136 | 385,024 |
| Batch receipts | 5,963,776 | 262,144 |
| Stream and epoch checkpoints | 327,680 | Included in total |
| Conflict evidence | 32,768 | Included in total |

The per-class ledger body sizes averaged 928 bytes for an index reading, 932 for last price, 952 for a trade, 1,028 for a quote image, 1,040 for top of book and a quote snapshot, 1,020 for a depth update and 1,156 for a depth snapshot. These sizes include timestamp and source-context fields carried in each record. Scope, source and instrument information is also recorded once per stream. The report does not separate every metadata field from JSONB overhead. A standalone UUID occupied 16 bytes and a bigint 8 bytes. That is a width measurement. A stable surrogate mapping, its lookup and its restore cost were not exercised. Permanent UUIDs remain the identity contract. The candle index footprint grew from 131,072 to 385,024 bytes in these two small fixtures with the added paging projection.

## Regression and fault evidence

The final core oracle passed exact mixed values, sequence identity, nanosecond timestamps, signed prices, null versus zero, depth delete and reconstruction, checkpoint and segment reconciliation, revision fencing, concurrent correction reads, cursor reuse after service restart, explicit expiry and grant revocation, retention generation invalidation, reader lock timeout and synthetic gap repair. The existing finite and continuous isolated cases passed. The continuous fault injector follows the same blocked receipt write after the receipt statement gained its quality-record CTE. It asserts the lock is held by the test before terminating the writer.

The two-trial finite recovery run `179b440acb894479a4304a8511d811ca` withheld the successful COMMIT reply and recovered the exact 128-receipt prefix. A separate epoch was captured during database outage. After immediate PostgreSQL restart, the committed fingerprint remained intact and the outage epoch replayed with the matching live digest and exact database fingerprint. The first one-trial invocation `fb61ee96460148b9b2eff5ff5122b8d2` retained the lost-ACK evidence and failed when the harness attempted to replace that same epoch's catalog generation. The manifest fence rejected the attempted replacement. Use two trials to exercise both scenarios on separate epochs.

Formatting, warning-denied all-target/all-feature Clippy, locked debug and release compilation, 66 root tests, 15 experiment tests and Java/Protobuf interoperability passed. All 167 catalog labels matched the previous run. Both history migrations were left in their proper order, and the first history migration retained its original bytes. All 14 authoritative migration hashes, 50 protected source artifact hashes and seven Phase 3R archive hashes matched. The original 49 statuses remain 12 verified, 35 partial and two open. Earlier virtual-machine and Windows results retain their original scope. [Original traceability](REQUIREMENTS_TRACEABILITY.md)

## Reproducing verification

Use `python scripts/test-history-slice.py --pg-bin target/phase-3r/pg187-lab/pgsql/bin --core`. This creates its own loopback cluster and disposable history and authority databases. The harness writes integration logs and evidence to a separate directory under `target/phase-3-core` and stops the isolated cluster.

The final quiet run records `mixed.json`, `mixed-profiles.json`, `chart-1000.json`, `integration-resources.json`, `storage.json` and the integration logs. The working-tree changes remain local on top of `8fdc738`. The persistent continuation note is `target/phase-3-core/checkpoint.txt`.
