# Phase 1B synthetic benchmark

The Phase 6 performance register records incremental portfolio valuation, repeated reconstruction, synthetic durable ingestion and the bounded read baselines. [Portfolio performance](PHASE_6_ASSIGNMENT_1.md#performance-and-release-status)

For the derivative publication baseline, reader matrix and PostgreSQL statement measurements, see [Phase 1D-P](PHASE_1D_P.md).

## Method

The benchmark used Rust 1.99.1, SQLx 0.8.6, PostgreSQL 18.6 and Windows 11 build 26300 on an AMD Ryzen 7 8845HS with 8 cores, 16 logical processors and 15.3 GiB of physical RAM. Each size used an optimized Rust test binary, a fresh local SCRAM cluster and a client connected over loopback. Compilation, cluster initialization, migrations, file generation and the one-row seed publication are excluded from import time. The workload starts with an empty catalog apart from the seed. Accepted rows are new synthetic issues and listings. Four synthetic share classes share an issuer key where applicable.

The CSV generator produces the stated source row count and exact duplicates when the source count exceeds the number of accepted rows. These workloads are synthetic and do not represent Indian exchange catalog size.

```powershell
.\scripts\test-db.ps1 -Offline -BenchmarkRows 10000
.\scripts\test-db.ps1 -Offline -BenchmarkRows 100000
.\scripts\test-db.ps1 -Offline -BenchmarkRows 1000000
```

The runner emits `BENCH_RESULT` JSON and PostgreSQL plans. Parser time is the time spent in upstream CSV record reads, which also hash and archive the source bytes. Validation time includes crosswalk validation and source normalization and deduplication. End-to-end time includes validation, evidence staging, writes and commit. Publication time includes lock acquisition and commit. Lock time is a client-side estimate measured from the return of the reservation call through receipt of the commit response.

The benchmark runs one warm exact symbol-series lookup from a separate read-only connection while publication is in progress. Percentiles use individual query wall times. It measures this lookup shape at one-reader load. Peak memory is the Windows working-set high-water mark for the benchmark and importer process combined, excluding PostgreSQL. Database growth uses `pg_database_size` after publication and before replay, excluding WAL, the retained files and temporary archive storage.

## Results

| Source rows | Unique accepted | Parse rows/s | Validation rows/s | End-to-end source rows/s | Published unique rows/s | Import s | Publish s | Lock s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 10,000 | 2,157,311 | 287,687 | 833 | 833 | 12.005 | 11.636 | 11.635 |
| 100,000 | 25,000 | 2,434,743 | 1,314,361 | 3,074 | 769 | 32.527 | 31.426 | 31.425 |
| 1,000,000 | 50,000 | 2,363,371 | 1,570,605 | 22,133 | 1,107 | 45.181 | 42.107 | 42.106 |

| Source rows | Peak working set MiB | Database growth MiB | Concurrent samples | p50 ms | p95 ms | p99 ms | Replay end-to-end ms | Replay publish ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 21.88 | 35.31 | 756 | 0.303 | 0.602 | 2.225 | 85.169 | 1.994 |
| 100,000 | 33.03 | 89.18 | 2,040 | 0.303 | 0.587 | 1.095 | 174.692 | 1.185 |
| 1,000,000 | 53.09 | 176.91 | 2,733 | 0.338 | 0.646 | 1.654 | 1,216.310 | 3.874 |

## Query plans and engineering implications

The reader used `identifier_assignment_scoped_value_excl` with namespace, segment scope, symbol, series and effective-time containment as index conditions. Current recorded state used an `upper_inf(recorded_during)` filter. An actual single-row lookup on the warm seed after the 100,000-row case reported 0.068 ms of index-scan execution. The sample identity query used nested index scans on the ISIN binding, issued security, issuer registry link and segment listing. The 10,000-row run reported 0.286 ms execution for that identity probe.

The first 100,000-row attempt took 146.665 s end to end. The first million-row attempt rolled back after the listing-state statement reached its 120-second timeout, about 593 seconds into the test. PostgreSQL identified the listing-state statement in its log. The revised query uses bounded per-key lookups for existing lines and skips history probes for listings created in the same transaction. It still checks symbol ownership for every line. Evidence staging reuses IDs returned by successful inserts.

In the instrumented 10,000-row runs, listing-state reads went from 4.844 s to 0.216 s and evidence staging went from 3.861 s to 0.303 s. The revised 100,000-row run took 32.527 s. Its listing-state reads took 0.648 s, and canonical identity resolution took 22.006 s of the 31.425 s lock hold. The million-row rerun committed 50,000 unique rows. Its listing-state reads took 1.002 s, and canonical identity resolution took 27.254 s of the 42.106 s lock hold. These are individual desktop runs. Raw throughput and unique published throughput differ because exact duplicates are removed.

The import uses 2,000-row bound parameters, SQLx statement caching and one writer connection. CSV streaming limits raw-buffer memory. Planning records remain in memory by unique key. A lookup cache avoids repeating the canonical resolver for other lines of the same ISIN in the same import. COPY staging would require a scoped staging relation and an operational cleanup policy. The measured evidence stage is outside the lock and took 1.893 s in the million-row run. The next optimization investigation should target canonical resolver work under the lock. Establish a workload-specific lock budget before onboarding large novel catalogs or adding parallel writers.

## Phase 1E investments

The Phase 1E report records native offline parsing per file and release-mode synthetic publication. It measures exact replay separately from a new artifact with unchanged facts, and reports server execution, after-dispatch and scheduled end-to-end reads. [Phase 1E measurements](PHASE_1E.md#performance-and-query-plans)

## Phase 1F listed derivatives

Release measurements cover the public MCX exports, the excluded equity F&O master and listed derivative fixtures. The report separates exact replay, a new unchanged revision, initial loads and incremental amendments. [Phase 1F measurements](PHASE_1F.md#performance)

## Phase 1G runtime instrument catalog

Release workloads measure in-process exact and approximate lookup, bounded chains, runtime catalog construction, replacement with pinned concurrent readers and PostgreSQL projection reads. Timings have separate client, database and publication boundaries. [Phase 1G benchmarks](PHASE_1G.md#performance)

## Phase 2A current market state

Release workloads cross three state sizes with three offered rates, plus a short stress burst, explicit overload, replay and catalog replacement during active processing. The report distinguishes normalizing and applying events, queue wait, observed reception-to-apply latency and scheduled end-to-end latency. [Phase 2A measurements](PHASE_2A.md#performance)

## Phase 2C candles and analytics

Release fixtures measure incremental aggregation, chart reads, corrections, scheduled traffic, catalog replacement and endurance. Separate analytical kernels compare row and column layouts, signed SIMD reductions and aligned multi-timeframe aggregation. [Phase 2C measurements](PHASE_2C.md#release-measurements)

## Phase 2D distribution gateway

The release fixture verifies scoped fan-out over real TLS WebSockets with a reference consumer. The saved reports count offered observations, verified records, required continuity, coalescing, elapsed deadlines and completed sessions separately. A highly popular instrument can saturate the serialized fan-out scheduler within a bounded queue envelope. [Phase 2D workload and limits](PHASE_2D.md#measurements-and-verification)

## Phase 2E publication and messaging

Paired Windows loopback runs repeat the Phase 2D inputs and break out missed deadlines, client completion, queue pressure, retained payloads and encrypted traffic. Separate profiles measure publish lock acquisition and hold times. The channel experiment compares equivalent bounded single- and multiple-producer topologies. The fan-out worker model isolates shared-buffer routing costs. The staged soak covers catalog rotation, source gaps, subscription churn and resource cleanup. [Phase 2E results](PHASE_2E.md#results) [Endurance and recovery](PHASE_2E.md#recovery-and-endurance)

## Phase 3R historical database evaluation

The evaluation separates producer schedule, database acknowledgement, query visibility and post-restart verification. Results identify native Windows runs and the common Linux comparison separately. Revision completeness and verified restore are selection gates. [Evaluation report](PHASE_3R.md)

The GitHub workflow completed the matched smoke, million-observation comparison, full archive restoration and follow-up chart and retention checks. All three exact restore oracles matched. The standard run missed the 100,000/s ingestion and 20 ms unbounded chart p99 objectives. A separate matched 155,000-candle query round measured bounded Rust p99 of 10.98 ms for TimescaleDB, 39.63 ms for QuestDB and 87.44 ms for ClickHouse. Preserve the first archive failures, unbounded reader pressure failures, original query timings and later passes separately. Each hosted VM is its own comparison round. [Matched ingestion](PHASE_3R.md#first-million-observation-round) [Chart plans](PHASE_3R.md#chart-query-planning-and-pruning) [Restore results](PHASE_3R.md#matched-crash-and-restore)

## Phase 3 integrated history lifecycle

The lifecycle harness measures rowstore and columnstore within the same integrated schema. It preserves warm bounded chart execution, end-to-end Rust latency, complete restore digests, and matched batch drain and source-permission timings as separate evidence. The Windows co-location probe runs the TLS gateway and integrated history as independent processes. The private Linux smoke workflow needs a verified no-cost runner allocation before dispatch. [Lifecycle workload and results](PHASE_3_LIFECYCLE.md)

The closeout adds an exact one-million-trade Windows diagnostic, queue and journal stage timing, a TLS/WebSocket same-feed test, a small historical derivative-chain oracle and raw-amendment reconstruction. Keep scope and failed attempts when using the numbers. [Final benchmarks and acceptance status](PHASE_3_FINAL.md)

## Phase 6 Assignment 1 portfolio accounting

Release fixtures evaluate 100, 1,000 and 10,000 positions, selective valuation and equivalent full recalculation, one to 1,000 books sharing an instrument, exact acquisition-lot releases and bounded journal replay. A paired 100-lot weighted workload measures the effect of the exact rebasing shortcut. The Windows PostgreSQL 18.7 fixture separates client-observed authorization and lock wait from isolated server plan timing. It retains both the original empty-position trial and the seeded follow-up. [Results and commands](PHASE_6_ASSIGNMENT_1.md#performance-and-release-status)

## Phase 6 Assignment 2 portfolio analytics

The calculation baseline covers 252 to 2,520 observations and 100 to 10,000 positions. It retains exposure update versus exact repeated calculation, XIRR, rolling risk, covariance, linked attribution, scenarios, concurrent numerical computation and historical correction work. The isolated SQLx fixture exercises account and market-data authorization and keeps its timing distinct from computational kernels. [Results and commands](PHASE_6_ASSIGNMENT_2.md#initial-performance-baseline)

## Phase 6 Assignment 3 live portfolio

Retain the release distinction between eligible market inputs, individual dependent updates, warm TLS snapshots, authorized historical reconstruction and Android app stage timing. Hot-instrument bursts, mixed-read fixtures and retained mark coverage have distinct results and resource budgets. Earlier catalog, gateway, historical, execution and Android qualification targets remain open. [Evidence and commands](PHASE_6_FINAL.md#measurement-boundaries-and-reproducibility)
