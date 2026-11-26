# Phase 3 engineering closeout and owner review

## Decision

**Recommendation: Phase 3 is substantially implemented, with outstanding acceptance gates.** The lifecycle baseline is local commit `fbef3ce`, following core commit `2046878`. This review adds measured engineering evidence to the scope approved in ADR 0007.

| Question | Decision |
| --- | --- |
| Is the synthetic historical backend implemented? | The bounded core is implemented and exercised through normalization, durable capture, storage, retrieval, maintenance and restore. Synthetic trade amendments now rebuild covered one-second and higher-timeframe candles through the existing analytics engine. The documented limits on complete coverage, interval size and retention apply. |
| Did it satisfy the applicable acceptance criteria? | Scoped financial, cursor, correction, retention and recovery gates passed. A 1M trade-only run and bounded Windows chart tests passed at their measured scopes. The representative sustained, burst, mixed, recovery and resource ceilings remain open. |
| Is it qualified for authorized live integration or production? | Authorization and deployment qualification remain outstanding. Real recordings, source mappings, exact commercial-use terms, dedicated Linux capacity and documented disaster-recovery approval are prerequisites. |

Formal Phase 3 completion remains pending owner review. The Phase 4 proposal has its own scope and requires explicit owner approval. [Requirements traceability](REQUIREMENTS_TRACEABILITY.md) · [Approved storage decision](decisions/0007-historical-storage-evaluation-gates.md) · [Phase 4 entry proposal](PHASE_4_ENTRY_PROPOSAL.md)

## Queue overflow and the matched trade-only rerun

The earlier 2,000 frames/s run reconciled 638,450 observations and stopped with `QueueOverflow` in epoch 7. Live decoded 99,900 trades in that epoch and durable history kept the exact 39,050-record prefix. Ready segments peaked at 13 of 96. The largest measured file-open/write span was 7.13 s, beyond the roughly 4.1 s reservoir of the 8,192 volatile slots at that offered rate. Maximum database COMMIT in the affected epoch was 163 ms.

The independent 1,500 frames/s retry reconciled 137,905 observations and overflowed in epoch 2. It experienced 2.48 s journal sync, 2.50 s COMMIT and 10.03 s oldest pending-segment age, as well as a 1.52 s open/write span. It had 20 of 96 ready segments. The lower rate faced a different sequence of I/O stalls. The two runs did not establish a steady downstream throughput deficit or an allocation limit. They isolate temporary latency while leaving the filesystem, storage-driver and operating-system contributions unresolved. Keep the failed runs as distinct evidence. [Lifecycle measurements](PHASE_3_LIFECYCLE.md#integrated-write-and-chart-profiles)

The targeted changes reuse fixed-purpose journal buffers, append checksummed records directly and move CLI diagnostic writes to a bounded, nonblocking reporting channel. Persisted record bytes, file synchronization, checksums, publication, queue capacity and the synchronous PostgreSQL commit boundary remain the same. Queue diagnostics record admitted frames, high-water estimate, first full timestamp and maximum enqueue-to-dequeue delay. A disconnected receiver has a distinct stop disposition. Journal profiling now separates file open, write, sync, rename/metadata publication, quota scan and reclamation.

The new independent Python oracle reconstructs PAR2 source sequences, microsecond timestamps, prices and quantities without calling the Rust normalizer. SQL fingerprints the ordered durable rows. A separate per-second oracle verifies OHLC, counted trades, integer volume and every provisional and final edition. Query-visible fact, identity, durable receipt and producer-checkpoint counts reconcile by epoch.

| Windows 2,000 frames/s rerun | Result |
| --- | ---: |
| Offered frames | 1,002,000 |
| Live and durable trades, exact SQL comparison | 1,000,998 |
| Exact candle editions | 1,002 |
| Durable receipts including closes | 1,001,031 |
| Sealed epochs, gaps and reclaimed segments | 11, zero, 3,833 |
| Measured producer / drain time, sum of epoch spans | 501.01 / 502.29 s |
| Maximum sampled pending spool / age | 271,291 bytes / 454 ms |
| Highest capture occupancy / queue wait | 373 frames / 151 ms |
| Dropped diagnostic events | Zero |

The schedule resets at each sealed epoch, allowing reconciliation between epochs. This is a million-observation trade-only diagnostic. It leaves continuous market-session and representative mixed-load throughput open. The same input rate, queue and byte limits support comparison with the earlier 2,000/s run. The changes were applied together and host conditions were uncontrolled, so the passing result does not isolate their individual effects. Evidence is in `target/phase-3-lifecycle/6611be40a39942e2bcb2b27fa2c6f192`.

| Stage | Samples | Median | p99 | Maximum |
| --- | ---: | ---: | ---: | ---: |
| Journal open | 3,833 | 0.50 ms | 1.23 ms | 97.09 ms |
| Journal write | 3,833 | 0.60 ms | 5.50 ms | 42.58 ms |
| File sync | 3,833 | 0.89 ms | 14.37 ms | 106.17 ms |
| Publication | 3,833 | 1.17 ms | 2.50 ms | 16.08 ms |
| Reclamation checkpoint/removal | 3,833 | 4.22 ms | 19.26 ms | 125.11 ms |
| COPY send and finish | 3,845 | 3.54 ms | 6.18 ms | 23.79 ms |
| Global identity stage | 3,845 | 10.20 ms | 20.58 ms | 119.71 ms |
| Receipt stage | 3,845 | 4.72 ms | 11.04 ms | 128.57 ms |
| Synchronous COMMIT acknowledgement | 3,845 | 26.29 ms | 75.41 ms | 158.05 ms |

Live normalization, market application, candle, calendar schedule and offer timings are per-epoch fields in `scale.json`. These stage timers are wall clock spans and include scheduler effects. Operating-system I/O wait, sync device service time, per-index CPU and database maintenance activity lack independent attribution. One workload passed with no increasing endpoint backlog. A continuous fixed-rate guarantee still requires repeated host-representative profiling.

## Amendments, analytics and shared feed

- The reconstruction code loads a bounded repeatable-read snapshot of the sealed trade window, applies the most recent evidence-backed amendments and feeds exact values to a separate instance of the existing candle engine. It verifies the original calendar and financial terms, rejects incomplete retained input, and uses the stream visibility and prior-edition fences on atomic publication. Retention advances both visibility and retention generations. Old raw rows and editions remain readable. An isolated oracle replaces one trade and cancels two, verifies corrected daily OHLC `−100 / 50 / −100 / 50`, volume 11, trade count three, a one-second tombstone, unchanged original raw rows and idempotent reconstruction after restart. Whole-period wider fixture tests exercise hourly, weekly and monthly replay. A weekly or monthly **amendment reconstruction** oracle, multiple-era rebuild, operational scheduling and native source amendment semantics remain open. [Reconstruction code](../src/history/rebuild.rs) · [Integration oracle](../tests/history_core/rebuild.rs)
- Historical derivative-chain analytics use a fixture projection in a disposable SQL table. Four independently mapped contracts feed actual PAR2 OI normalization and the journal. The oracle separates two eligible contracts from another underlier and a contract expired at evaluation time. Exact strike 100.25, opening and latest OI, signed change +5/−15, and retained zero passed. The SQL fences instrument, listing, dataset and specification. Thirty probes had 1.81 ms median and 12.56 ms maximum after dispatch. One instrumented server plan took 0.245 ms and hit 21 shared buffers. Full canonical catalog publication, larger chains, chain-specific interference and resource attribution remain open. [Chain oracle](../tests/history_core/chain.rs) · [Prior analytical results](PHASE_3_LIFECYCLE.md#analytical-probes)
- In the same-feed test one normalized engine callback feeds current market state, analytics, the real TLS WebSocket gateway and the optional authorized history subscriber. Each of five trials moves 120 observations through one hot instrument, with four actual clients and one briefly delayed reader. All clients verify 29 trades, signed values, ten depth deltas and candle continuity, with zero reliable overflow. The history-enabled trials reclaim the journal and verify exact raw sequences through the entitlement boundary. One trial interrupts the historical write endpoint, observes three retries and an empty initial history page, then reconciles the full journal after reconnecting the drainer. The gateway finishes independently. Production-shaped catalog replacement, upstream-feed reconnect and maintenance overlap at capacity remain open. Preserve the previous 5,000- and 10,000-client limits. [Same-feed oracle](../tests/history_core/same_feed.rs) · [Prior gateway performance](PHASE_2E.md)

| Same-feed trial, 116 trade deliveries each | Dispatch to received p99 | Maximum | Live callback and local handoff p99 |
| --- | ---: | ---: | ---: |
| 2 ms source delay, baseline | 2.63 ms | 5.01 ms | 158 µs |
| 2 ms source delay, history enabled | 0.48 ms | 0.49 ms | 292 µs |
| 100 µs source delay, baseline | 25.16 ms | 25.90 ms | 69 µs |
| 100 µs source delay, history enabled | 19.61 ms | 20.19 ms | 29 µs |
| 100 µs source delay, history endpoint fault | 7.95 ms | 8.52 ms | 50 µs |

The source delay is a fixture pacing input. Windows scheduling and the delayed reader contributed to the results. The dispatch timer begins before normalization and ends at client receive. This small sample cannot establish a performance gain or a steady system budget. [Artifact location and verification](#verification-and-remaining-requirements)

## Performance and capacity disposition

| Original objective or matrix | Status and scope |
| --- | --- |
| 100,000 observations/s sustainable | **Missed** in matched Phase 3R. The new 2K/s exact Windows result is partial integrated evidence. |
| 500,000 observations/s controlled burst | **Missed** in the original matched evaluation. Integrated burst reconciliation remains unrun. |
| Warm server 1,000-candle p99 below 10 ms | **Achieved locally** at 8.09 ms in the saved 200-request run. Includes independent server execution probes, excluding planning, wire and Rust work. |
| Complete Rust 1,000-candle p99 below 20 ms | **Achieved locally** at 16.46 ms in the earlier run and 18.22 ms in the final 200-request rerun, counting the authority, SQL, network, decoding and page construction. The new server p99 was 8.31 ms. Other contended and quiet trials missed one or both gates. This is partial qualification. |
| Zero incorrect records and zero unexplained acknowledged loss | **Achieved** within compared synthetic oracles, retained process/replay fault cases and local restore. Provider, power, disk, node and off-host loss domains remain unqualified. |
| Bounded memory and backlog | **Partial**. Queue, spool and admission guards held in tested windows. At 2K/s a million exact trades passed. Earlier Windows and higher-rate tests reported explicit gaps. Dedicated-host steadiness remains open. |
| 1M, 10M, 50M, 100M | One-million trade-only run passed. Representative 1M mix and 10M, 50M and 100M integrated trials remain unrun. |
| Other original matrix cells | Keep the per-rate, batch, reader, maintained-storage and cache statuses recorded in Prompt 2. Aged probes are warm local measurements. Genuine cold-cache tests and a market-session endurance workload remain unrun. [Lifecycle matrix](PHASE_3_LIFECYCLE.md#reproduction-and-workload-limits) |

## Storage, operations and authorization

Compression reduced the measured integrated observation and candle hypertables by 11.56× and 18.67× respectively. These ratios include chunk indexes and TOAST in the measured tables. The permanent global identity ledger, immutable receipts, checkpoint, amendment, gap, retention and conflict tables use separate allocated pages. Paired layout comparisons, sampled conversion WAL and scratch, and local aged backup bytes are in the lifecycle record. True peak conversion disk demand and approved maintenance scheduling require representative measurement. Original historical migration hashes remain unchanged. The rebuild uses optional fields in the existing receipt format and keeps old canonical serialization. [Physical and backup accounting](PHASE_3_LIFECYCLE.md#local-measurements)

The final expanded local fixture snapshot `c827fcc6` accounted for 125,122,239 database bytes and 150,994,944 allocated WAL-directory bytes. The main fact and candle hypertables used 22,134,784 and 1,245,184 bytes, with 15,499,264 and 212,992 index bytes. Identity and receipt relations used 45,924,352 and 42,786,816 bytes, including 8,118,272 and 2,965,504 index bytes. Stream and epoch checkpoints used 679,936 bytes. Amendment lineage used 49,152, gap repairs 24,576, quality intervals 114,688, conflicts 32,768 and the three retention relations 98,304 bytes in total. Remaining space includes extensions, metadata, standard catalogs and allocation overhead. The point observation saw zero temporary-file bytes. The steady scale diagnostic measured journal backlog and reclaimed bytes separately. Conversion scratch and local backup use separate samples and must not be added as concurrent peak estimates.

Retention uses a bounded per-class cutoff, holds, active-epoch checks, idempotent receipt and shared/exclusive transaction fence. Cancellation, expiry rejection, protected rows, termination before receipt and subsequent exact recovery remain tested. The underlying deadlock evidence is preserved. The advisory protocol uses database-wide admission and does not prove arbitrary direct-SQL overlap. Aged backup restoration verifies exact relation fingerprints and current entitlement revocation through the separate source authority. It covers local logical recovery only. [Maintenance design](PHASE_3_IMPLEMENTATION_SPEC.md#maintenance-and-query-admission) · [Lifecycle oracle](../tests/history_core/lifecycle.rs)

The authority checks source, scope, action, effective time and system-recorded time. Raw and derived grants and cursor reuse after revocation are tested. The cursor binds the series, request, account, grant, expiry, frontier and retention generation. Writer and reader limits remain explicitly bounded. SQL uses typed binding for values, fixed statements for storage actions and allowlisted relation names. The disposable history roles are privileged lab accounts. Deployment requires independently provisioned least-privilege application, maintenance and backup roles, database connection security, operating-system ACL enforcement for journals and backups, cursor key distribution, and redaction proven on deployment telemetry. The lab passes credentials in process-local environment, and the private workflow archives only named synthetic evidence. Protected inputs and credentials stay outside the tracked diff.

The RustSec scan used advisory database commit `c9f6c91a44dbad9d71742329e9df061279f9c4be`. The lockfile reports SQLite RUSTSEC-2026-0459 and RSA RUSTSEC-2023-0071. Both are on inactive SQLx driver branches for the integrated build. Chrono 0.4.45 has maintenance notice RUSTSEC-2026-0543 on the active graph. Review deployment-specific SBOM, package patches and the commercial application model as separate release gates. PostgreSQL 18.7 and TimescaleDB 2.32.1 remain pinned. [RustSec database](https://rustsec.org/advisories/) · [PostgreSQL release](https://www.postgresql.org/docs/18/release-18-7.html) · [TimescaleDB release](https://github.com/timescale/timescaledb/releases/tag/2.32.1) · [Edition matrix](https://www.tigerdata.com/docs/get-started/choose-your-path/timescaledb-editions)

## Integrated Linux execution

Private repository access passed. The billing usage endpoint returned HTTP 404 with insufficient scope to verify included minutes. The workflow remains undispatched and no billing changes were made. The pinned workflow is manual, with Ubuntu 24.04, Rust 1.99.1, a pinned TimescaleDB image, searchable run evidence, an allowlist, an isolated loopback server and bounded job, CPU, memory and disk headroom. Static verification is separate from runtime. The manual procedure uses the approved private ref after the owner verifies included capacity. A successful hosted run would qualify that shared runner only. [Workflow](../.github/workflows/phase-3-integrated-linux.yml) · [Dispatch procedure](PHASE_3_LIFECYCLE.md#reproduction-and-workload-limits)

## Verification and remaining requirements

The final regression checkpoint lists fresh formatting, warning-denied Clippy, locked builds, 66 root tests, 15 experiment tests, 167 isolated PostgreSQL labels, both legacy historical cases, full lifecycle restore and Java interoperability separately from inherited evidence. The current finite recovery run independently verified the 128-receipt lost COMMIT, immediate PostgreSQL restart, live digest and outage-journal replay. The current integrated run checked 13 exact restored tables and permission revocation. Its data, including the same-feed, chain, chart, maintenance and restore oracles, are in `target/phase-3-lifecycle/0a96930704424264bb61d4b159a704d5`. The earlier matched database and Windows evidence remain intact. The history store, market engine, transport, canonical identities and transaction ownership follow the original seven ADRs and roadmap.

| Category | Exact remaining requirement and minimum evidence |
| --- | --- |
| A. Unfinished implementation | Finish affected weekly/monthly and multiple-epoch correction oracles, automated safe repair scheduling, representative chains and same-feed lifecycle/backpressure coverage. Archive requires a permission-aware immutable export manifest, exact restoration, custody and deletion across all copies. |
| B. Unresolved correctness | Establish exact derived scope after expired/incomplete raw coverage and after publisher or catalog replacement alongside live feed. Confirm old-format populated upgrade and operational rollback with exact receipts, editions and entitlement state after restore. Keep source sequencing and gap repair evidence-based. |
| C. Unmet performance | Qualify original sustained 100K/s and 500K/s burst deadlines, combined server/Rust chart tails, backlog and resource ceilings with correctness throughout. Preserve the failed cells. |
| D. Infrastructure-dependent | Verify the shared-runner allocation or a dedicated Linux host, then run the complete mixed, cold/aged, maintenance, 10M+ and endurance matrix. Verify physical disk, host and power loss and off-host restoration. |
| E. Authorization-dependent | Obtain written rights for capture, storage, correction, replay, usage, retention, backup and transfer. Qualify current native provider mappings, access permissions and data. Approve exact TimescaleDB edition use and feature inventory. |
| F. Production release | Agree numerical RPO/RTO, source/class retention, headroom and capacity, off-host restore and tested rollback. Verify least privilege, monitoring and on-call obligations. |
| G. Previously approved deferrals | Preserve Parquet/DuckDB archive evaluation and separate research infrastructure. Preserve downstream portfolio, execution, rendering and operational platform boundaries. |

The incomplete items above retain their original phase obligations. See the per-section dependencies and release scopes in the traceability record. [Traceability](REQUIREMENTS_TRACEABILITY.md) · [Operational register](OPERATIONAL_RISKS.md)
