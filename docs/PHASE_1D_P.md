# Parity Phase 1D-P

## Final Instrument Master optimization pass

The final pass recommends proceeding with Phase 1E engineering against the offline catalog. The largest matched optimization was the 100-contract update on the 100K catalog. It fell from 45.73 seconds to 975 ms. The completed matrix measured normal-sized amendments under two seconds of writer hold, while a new 100K full artifact with unchanged facts held the lock for about 504 seconds. Real source publication and customer-facing latency require separate acceptance. See [Operating budgets and Phase 1E](#operating-budgets-and-phase-1e).

Identifier persistence has two distinct costs. Initial loads must insert three assignments per contract and maintain their indexes and constraints. Incremental loads first need to find the few assignments that actually change. The latest baseline hit a particularly expensive plan in that second path. A 100-contract lot-only update spent 44.39 seconds in the alias close statement, which registered about 31.8 million shared-buffer hits and changed zero aliases. Earlier Phase 1D-P runs of the same update took 1.50 seconds overall, demonstrating material plan variability. The final pass targets that no-op work while retaining the durability and integrity of real writes.

### Implementation

The alias writer now sends typed UUID and text arrays in bounded chunks. Scope and namespace IDs are resolved once. Existing listings use one correlated temporal lookup per alias and close changed rows by ID. The update returns the affected values, effective bounds and original evidence. The publisher inserts preserved effective prefixes and successors after closing every relinquished mapping across the batch. Newly created listings go directly to insertion. Unchanged aliases produce neither closure nor insert. Original and operative contract terms still use the existing exact decimal history path.

Parsing, normalization, deduplication and evidence staging remain outside the publication lock. Alias reconciliation must run against the catalog inside the same publication transaction. The new receipt exposes identifier planning and insertion wall time and the physical rows closed and inserted. A cross-batch test moves an exchange token between contracts on opposite sides of the 2,000-row chunk limit, verifies both temporal axes and checks that subsequent unchanged facts write no aliases.

### Attribution and COPY trial

The root-cause probe takes 6,000 committed synthetic primary aliases and explains the same insertion into disposable logged tables with progressively more components. It uses three repetitions and rolls back each insert. The production profile measures the live publication boundary and actual triggers separately. Neither probe changes the catalog invariants.

| 6,000-row probe | Median server execution | Median WAL |
| --- | ---: | ---: |
| Heap, generated columns and checks | 26 ms | 1.70 MB |
| Add primary and target B-tree indexes | 71 ms | 2.84 MB |
| Add equivalent GiST indexes | 355 ms | 6.92 MB |
| Use the temporal exclusion constraints on those keys | 630 ms | 6.90 MB |
| Add the catalog foreign-key checks | 1,087 ms | 6.93 MB |

The median increased by 45 ms for B-tree maintenance, 283 ms for GiST maintenance, and a further 276 ms when the equivalent GiST indexes enforced temporal exclusion. Adding foreign-key checks increased the median by 457 ms. The corresponding `EXPLAIN` output reported a 525 ms median sum of foreign-key trigger timings. These are differences between variants, with natural variation between repetitions. The clones start empty and omit the catalog stamping and binding triggers. Their cache and deferral conditions differ from the full catalog. The Phase 1D-P live function profile measured 13.65 seconds of row stamping across the catalog and 4.31 seconds of identifier binding during a 100K publication. These timings overlap statement totals.

A narrow 6,000-row transport probe measured approximately 0.11 ms per warm local round trip. Median SQLx argument construction and encoding took 0.73 ms for typed arrays and 1.17 ms for JSONB. The CSV encoding step for COPY took 0.63 ms. Median send plus server execution into a temp table was 9.33 ms for arrays, 26.16 ms for JSONB and 22.51 ms for COPY. These are two-column transport measurements and exclude constraints. COPY did not reduce this batch's combined time. It would also require a staging lifecycle and privileges absent from the ingest role. Typed batches preserve that role boundary. The experiment leaves network and driver decoding costs combined in client elapsed time. [PostgreSQL COPY](https://www.postgresql.org/docs/18/sql-copy.html) · [PostgreSQL EXPLAIN](https://www.postgresql.org/docs/18/sql-explain.html)

### Matched publication profiles

Each before and after run used the same release profile, PostgreSQL settings, input hashes, seed catalog and concurrent one-reader full-chain workload. The profiler adds statement, function and I/O counters to these runs. The matrix below uses a separate scheduled workload for interactive latency.

| Metric | 10K before | 10K after | 100K before | 100K after |
| --- | ---: | ---: | ---: | ---: |
| Initial publication elapsed | 15.07 s | 12.34 s | 150.83 s | 150.14 s |
| Initial writer lock | 14.50 s | 11.74 s | 145.80 s | 144.28 s |
| Lock reservation call | 1.46 ms | 1.99 ms | 1.43 ms | 2.48 ms |
| Initial alias insertion, PostgreSQL execution | 6.49 s | 5.35 s | 72.97 s | 72.90 s |
| Initial identity resolution | 230 ms | 191 ms | 1.81 s | 2.60 s |
| Initial transaction commit | 20.7 ms | 2.2 ms | 23.7 ms | 25.6 ms |
| Exact replay elapsed | 187 ms | 138 ms | 1.91 s | 1.92 s |
| 100-contract update elapsed | 596 ms | 182 ms | 45.73 s | 975 ms |
| 100-contract update writer lock | 544 ms | 152 ms | 45.68 s | 927 ms |
| 100-contract alias reconciliation, server | 379 ms | 2.96 ms | 44.64 s | 8.51 ms |
| Peak Rust working set | 30.70 MiB | 30.49 MiB | 174.50 MiB | 174.22 MiB |

The initial 100K run accepted 100,000 contracts and inserted 300,000 assignments. Server time for those assignments was 72.90 seconds against 73.03 seconds of client wall time for typed insertion. That server work recorded about 20.3 million shared hits, 5,020 shared reads, 167 ms of timed reads and 481.57 MB of statement WAL. The same transaction spent 10.42 seconds on deferred checks across the catalog. The dominant new-row costs remain server-side.

The 100-contract update committed no alias changes. Its prior close and insert statements accounted for roughly 31.8 million shared-buffer hits. The new indexed probe used 1,324 hits and read 184 blocks into shared buffers, and the publisher issued no successor insert. PostgreSQL block reads may be served by the OS cache. The after receipt measured 12.84 ms of client alias reconciliation and 3.75 ms of commit. Rust-side input preparation, validated identity lookup and SQLx execution are separate stages in the receipt where measured. The residual difference from server time includes query setup, encoding and decoding, scheduling and loopback transfer.

The read-only plan probe held input and predicates constant across 300 unchanged aliases on the 10K catalog. The join shape ran 300 exclusion-index scans with the listing, namespace and effective-range conditions and took 8.60 ms. The correlated shape used 300 per-key scans under `Limit`, then filtered out unchanged values, in 3.65 ms. The earlier small-plan join happened to choose the same index, so this isolated comparison does not reproduce the 100K plan incident. The full write statements and their actual buffer counts above show the large difference when PostgreSQL estimates change.

```text
Before shape  Nested Loop -> Function Scan (300 input aliases)
                          -> Index Scan on the primary-listing exclusion (300 loops)
After shape   Nested Loop Left Join -> Function Scan (300 input aliases)
                                   -> Limit -> Index Scan on the same exclusion (300 loops)
              Filter removes unchanged candidates before closure by assignment ID
```

After the 100K full load, database size was 498.83 MB before and 495.95 MB after. Measured catalog index bytes were 306.94 MB before and 304.05 MB after. WAL insertion position advanced 878.46 MiB before and 891.36 MiB after. These are independent runs with random UUID locality, so the small storage differences do not establish a reduction. The heap and index structures are unchanged.

The native NSE audit still used the same parser and computed the same 40,897,807-byte artifact checksum, row count and findings. Five release runs in this pass had a 692 ms median and 19.0 MiB peak working set. The measurement missed the prior 558.5 ms median.

### Scheduled workloads and recovery

The benchmark drives independent direct connections using the same fixed release schedule as Phase 1D-P. PostgreSQL server query time comes from its statement or plan profiler. After-dispatch latency starts just before invoking SQLx and includes database execution, transfer and row handling. Scheduling delay measures the difference between the scheduled deadline and dispatch. End-to-end benchmark latency runs from the scheduled deadline through the processed query result. Percentiles are calculated on each series of observations independently. The harness uses direct connections, so pool wait and API response processing were outside this measurement. Missed requests are counted separately from completed-request percentiles, alongside SQL errors and timeouts.

The no-database control used the same Tokio timer path for 40 deadlines per run. At 10K it recorded 7.53 ms p50, 14.53 ms p95 and 16.14 ms p99. At 100K it recorded 8.87 ms p50, 16.21 ms p95 and 17.16 ms p99. That isolates a scheduler contribution while retaining all of it in the end-to-end latency. The final 100K run had zero missed requests, errors or timeouts across the completed reader windows. An earlier 64-reader idle run recorded five misses.

| Provider point lookup | Samples | After-dispatch p50 / p95 / p99 | Scheduling p50 / p95 / p99 | End-to-end p50 / p95 / p99 |
| --- | ---: | ---: | ---: | ---: |
| 10K, eight readers during full import | 157 | 0.54 / 7.05 / 11.51 ms | 7.57 / 15.07 / 15.80 ms | 8.75 / 15.86 / 17.43 ms |
| 10K, eight readers during 10% amendment | 13 | 7.76 / 14.61 / 14.61 ms | 5.65 / 15.35 / 15.35 ms | 13.35 / 20.38 / 20.38 ms |
| 100K, eight readers during full import | 1,555 | 0.47 / 0.78 / 5.70 ms | 8.14 / 15.38 / 16.07 ms | 8.76 / 15.93 / 16.80 ms |
| 100K, eight readers during exact replay | 31 | 0.91 / 13.94 / 14.81 ms | 5.11 / 13.83 / 15.74 ms | 12.17 / 19.39 / 19.70 ms |
| 100K, eight readers during new unchanged snapshot | 5,839 | 0.47 / 0.73 / 1.11 ms | 7.96 / 15.27 / 15.95 ms | 8.52 / 15.79 / 16.58 ms |
| 100K, eight readers during 10% amendment | 106 | 0.49 / 8.85 / 11.64 ms | 7.88 / 14.90 / 15.36 ms | 9.03 / 16.13 / 25.98 ms |
| 100K, 64 idle reader connections | 366 | 0.60 / 15.19 / 29.41 ms | 2.37 / 6.64 / 7.97 ms | 4.02 / 17.04 / 32.76 ms |

The final 100K matrix delivered 10,885 requests during the full import at 79.9 queries/s, 217 during exact replay at 77.2/s, 40,871 during the unchanged snapshot at 80.0/s and 739 during the 10% amendment at 79.1/s. The 64-reader idle window reached 624.1/s. The 10K matrix also had zero misses, errors or timeouts. Exact replay and the smaller amendments have few observations per query. The 100K full-import filtered chain returned 45 rows and measured 5.90 ms after-dispatch p95 and 19.24 ms end-to-end p95. During the 10% amendment, the 111-row query measured 34.53 and 40.54 ms respectively. PostgreSQL plan timings are reported separately.

| Matrix publication scenario | 10K elapsed / lock held | 100K elapsed / lock held |
| --- | ---: | ---: |
| Initial publication with eight readers | 13.69 s / 13.13 s | 136.00 s / 130.82 s |
| Exact artifact replay | 241 ms / 0.65 ms | 2.66 s / 0.81 ms |
| New full artifact with unchanged facts | 3.14 s / 2.62 s | 510.80 s / 503.82 s |
| 0.1% amendment | 124 ms / 111 ms | 372 ms / 338 ms |
| 1% amendment | 184 ms / 153 ms | 1.73 s / 1.64 s |
| 5% amendment | 580 ms / 527 ms | 5.89 s / 5.59 s |
| 10% amendment with eight readers | 1.09 s / 1.02 s | 9.23 s / 8.69 s |
| Introduce, expire and reuse | 139 ms / 111 ms | 250 ms / 216 ms |
| Same-effective freeze correction | 126 ms / 115 ms | 122 ms / 106 ms |

Exact replay retained the original catalog version. The distinct unchanged snapshot retained evidence for its own revision and left the history row counts unchanged. On the 100K snapshot, identifier reconciliation accounted for 3.81 seconds of 501.17 seconds in the contract-write stage and closed or inserted zero aliases. The remaining time in that stage includes specification, terms and lifecycle reconciliation. The matrix did not profile those statements individually. Treat the bulk unchanged result as a separate limitation from alias reconciliation and exact replay. The repeated amendment measurements include lot, tick, strike and expiry changes. The introduction/expiry/reuse case closed three aliases and inserted six rows, including preserved effective prefixes. The correction test verifies earlier recorded views. The publisher restricts corrections to the current artifact at the same effective instant.

The 100K matrix database grew from 497.67 MB after the initial publication to 550.39 MB after the amendment sequence. Index bytes grew from 305.83 MB to 334.52 MB. Vacuum and analyze took 1.15 seconds and reduced estimated dead rows from 26,161 to 58. This synthetic sequence does not establish a long-term retention or vacuum schedule.

The post-interruption verification passed formatting, Clippy with warnings denied, debug and release compilation, all parser tests and all 138 isolated database checks. It covered fresh creation, populated forward upgrade, competing publication, replay, lock and statement timeouts, stale writers, rollback, terminated CLI recovery and cross-batch handoff. SHA-256 matched all eleven migration files against the pre-pass inventory. The final 10K matrix backup produced a 7.03 MB archive in 1.49 seconds. Restore took 5.45 seconds and matched the catalog version, inventory and bitemporal history fingerprints.

### Reproduction

```powershell
cargo fmt --all -- --check
cargo clippy --locked --offline --all-targets -- -D warnings
cargo test --locked --offline
cargo build --locked --offline
cargo build --release --locked --offline
.\scripts\test-db.ps1 -Offline
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 10000 -ReferenceProfile
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 100000 -ReferenceProfile
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 10000 -ReferenceMatrix -ReferenceBackupCheck
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 100000 -ReferenceMatrix
1..5 | ForEach-Object {
    .\target\release\parity-reference.exe audit --profile nse-fo-mii --file local-data/nse/derivatives/NSE_FO_contract_23112026.csv
}
```

Use the preceding Phase 1D-P source for the before profiles. The launcher sets up only disposable loopback clusters. The after profile prints identifier plan, clone and transport measurements after the application timing is complete.

PostgreSQL remains the authoritative catalog and transaction store. The storage decision records a future ClickHouse and TimescaleDB comparison on the same historical workload, and a post-commit versioned snapshot design for a future Rust runtime consumer. [Market-data storage plan](MARKET_DATA_STORAGE.md) · [Storage ADR](decisions/0003-market-data-storage-evaluation.md)

## Prior Phase 1D-P summary

The existing benchmark reproduced the 100,000-contract publication bottleneck at 173.56 seconds. The revised instrumented run took 159.43 seconds, with 155.00 seconds under the catalog writer lock. The 100,000-contract full-chain plan improved from 115.25 to 37.64 ms on the server. Identifiers remained the largest write cost. Full snapshots miss the 5-second and 60-second publication targets, and the large snapshot misses the 50-second lock target.

The changes preserve the atomic catalog transaction and the first ten migrations. Source access is unchanged. Real NSE publication still requires approved uses, verified provider semantics and identity crosswalks, and a supervised target. BSE still requires representative authorized files. [Phase 1D source verification](PHASE_1D.md)

## Environment and reproduction

The test host was Windows 11 Home build 26300 on an AMD Ryzen 7 8845HS with eight physical cores, 16 logical processors and 15.3 GiB of RAM. About 2.9 GiB was available during the initial environment check. The host has an SK hynix 512 GB NVMe SSD. Tests used PostgreSQL 18.6, Rust 1.99.1 and SQLx 0.8.6 through loopback. Cargo used the default optimized release profile and locked dependencies including Tokio 1.54.1, CSV 1.4.0, flate2 1.1.11 and serde_json 1.0.154. The test launcher creates and removes each SCRAM-authenticated cluster.

PostgreSQL used 128 MiB shared buffers, 4 MiB work memory, 64 MiB maintenance memory, a 4 GiB effective-cache estimate, 100 connection slots, a 5-minute checkpoint timeout, 1 GiB maximum WAL, and autovacuum and automatic plan caching. The runs retained `fsync`, `full_page_writes` and synchronous commit. The reference transaction uses 120-second lock and 300-second statement timeouts. Stats collection is an opt-in test setting using `pg_stat_statements`, function statistics and PostgreSQL I/O timing. Diagnostic extensions live in the disposable cluster. [PostgreSQL statement statistics](https://www.postgresql.org/docs/18/pgstatstatements.html) · [PostgreSQL monitoring](https://www.postgresql.org/docs/18/monitoring-stats.html)

```powershell
cargo fmt --all -- --check
cargo clippy --locked --offline --all-targets -- -D warnings
cargo test --locked --offline
cargo build --locked --offline
cargo build --release --locked --offline
.\scripts\test-db.ps1 -Offline
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 10000
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 100000
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 10000 -ReferenceProfile
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 100000 -ReferenceProfile
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 10000 -ReferenceMatrix -ReferenceBackupCheck
.\scripts\test-db.ps1 -Offline -ReferenceBenchmarkRows 100000 -ReferenceMatrix
.\scripts\test-db.ps1 -Offline -BenchmarkRows 10000
.\target\release\parity-reference.exe audit --profile nse-fo-mii --file local-data/nse/derivatives/NSE_FO_contract_23112026.csv
```

The reference benchmark commands without a profile or matrix flag retain the Phase 1D workload shape. The pre-change runs were captured before the index and query changes. The original Phase 1D source is needed to rerun that comparison. The report compares individual isolated runs. The two comparable workloads use 100 benchmark identities, one independently resolved equity and 100 seed derivatives. Each synthetic contract has one listing and three aliases. Inputs contain 5,516,001 or 55,835,360 bytes with zero duplicate contract records. File generation, build and PostgreSQL startup are outside application timings.

Use five sequential runs of the final audit command and take the median of its `elapsed_ms` fields. The file is already available locally. Network acquisition and provider download performance are outside the offline workload. The native path preserves line counts, findings and the raw file hash.

## Before and after

| Measurement | Reproduced 10K | Profiled 10K after | Reproduced 100K | Profiled 100K after |
| --- | ---: | ---: | ---: | ---: |
| End-to-end publication | 15.50 s | 13.50 s | 173.56 s | 159.43 s |
| New contracts per second | 645 | 741 | 576 | 627 |
| Writer lock held | 15.19 s | 13.20 s | 169.59 s | 155.00 s |
| Writer lock reservation call | 0.50 ms | 1.14 ms | 0.72 ms | 1.18 ms |
| Prevalidation, normalization and file hash | 112.8 ms | 109.7 ms | 1,424.5 ms | 1,625.4 ms |
| Underlying lookup | 1.6 ms | 5.0 ms | 13.1 ms | 18.4 ms |
| Total reference identity resolution | 158.2 ms | 202.5 ms | 1,968.7 ms | 2,235.1 ms |
| Exact replay | 202.9 ms | 181.3 ms | 1,886.2 ms | 1,839.9 ms |
| Updating 100 lots | 1.19 s | 0.59 s | 5.34 s | 1.50 s |
| Concurrent full-chain p99, Phase 1D method | 523.2 ms | 11.2 ms | 1,872.9 ms | 11.0 ms |
| Phase 1D method concurrent samples | 91 | 619 | 1,368 | 6,585 |
| Peak Rust working set | 30.53 MiB | 30.75 MiB | 174.36 MiB | 174.55 MiB |

The old concurrent reader returns the seed chain until the full publication commits. Its timer starts immediately before each request on the writer's executor. The improved hold time calculation starts after the reservation returns and ends after commit. For a matched profiling comparison at 10K, the pre-change profile registered 15.54 s total, 15.14 s held and a 493.9 ms concurrent full-chain p99. The separate concurrency matrix measures scheduled delays and distinguishes point lookups from chains.

A second after-change 10K profile measured 13.58 s end to end, 13.21 s held, 196 ms replay, 503 ms to change 100 lots, and 12.3 ms concurrent full-chain p99 from 645 samples. The reproduced 10K equity benchmark reported 15.56 s end to end, 15.02 s held, 1.73 ms concurrent exact-symbol p99 across 960 reads and 9.99 s in canonical resolution. Bulk derivative reconciliation looks up its existing underlying and identity keys in sets. The legacy equity resolver remains the separate resolution bottleneck for new issues.

## Root causes and changes

| Finding | Status | Evidence and action |
| --- | --- | --- |
| Chain joins traversed specifications outside the requested underlying. | Confirmed and resolved for the tested plan | At 100K the old bitmap scan yielded 100,100 specification versions before the hash join. The revised plan starts from 1,090 contracts and uses per-contract and per-listing temporal index probes. It returned the same 1,090 rows in 37.64 ms. At the same size the 665-row filtered plan took 25.01 ms versus 40.13 ms. |
| Identifier writes account for the largest fraction of publication time. | Confirmed and partially resolved | At matched 10K, the 30,000 assignment inserts fell from 7.61 to 6.50 seconds of execution. Migration `0011` leads with identifier value or listing ID in the existing GiST exclusions. Scope, series, effective range, recorded range and the primary predicate keep their original semantics. The rebuild requires a migration maintenance window. [PostgreSQL multicolumn indexes](https://www.postgresql.org/docs/18/indexes-multicolumn.html) |
| History SQL repeatedly delegates publication time to PostgreSQL. | Confirmed and partially resolved | Close and successor SQL now use scalar subqueries for the transaction's verified recording instant. At 10K the 100-lot update fell from 1.41 to 0.59 seconds in the statement profiles. Triggers independently enforce the recording instant on every write. |
| Synchronous file preparation occupies the writer's async executor. | Confirmed and resolved | The fixture loader runs blocking file I/O, decompression, validation and local archival on a blocking worker before taking the lock. The reader matrix uses a separate OS thread and separately logged-in reader sessions. |
| Exact replay and unaffected history did not require a new approach. | Existing implementation already satisfies the requirement | Replaying exact bytes acquires no new catalog version. A new artifact with unchanged assertions advances provenance and its checkpoint and leaves the four tested history row counts unchanged. The bulk resolver deduplicates underlying keys and omits history probes for all-new contract chunks. |
| Bulk data movement is smaller than constraint and index maintenance costs. | Deferred with measured justification | At 100K raw fixture validation took 1.63 s, evidence staging 2.73 s, combined identity resolution 2.24 s and contract writes 143.52 s. Per-chunk JSONB is encoded repeatedly, but the observed gap between SQL statement execution and contract-write wall time includes serialization, preparation, transfer and scheduling. Introduce COPY staging only when a controlled workload shows it can repay a staging lifecycle and permission change. |
| Buffer settings and WAL compression offer limited leverage on this workload. | Deferred with measured justification | The large identifier inserts used 72.45 s of server time and reported 158 ms of block-read time, 4,906 shared reads, 28,432 shared block writes and 2,089 full-page images. No temporary block writes appeared in the critical inserts. The release runs kept the PostgreSQL defaults. |
| Compact runtime cache, UUIDv7 and partitioning. | Deferred with measured justification | Tested point-read gaps include scheduler and client time. A serving layer, representative key reuse and a cache staleness budget are needed to justify a cache. The profile isolated the heavier writes but did not establish that UUID locality or partitioning would lower their cost. |
| OS-cold I/O and authorized live workloads. | Unverified due to environmental or source limitations | Buffer eviction resets the PostgreSQL cache in the disposable cluster. OS caches remain available. The source files are available for offline audits and real publication remains gated. |

### Stage breakdown and write amplification

At 100K the large profile measured 3.5 ms preflight, 46.4 ms archive finalization, 6.2 ms registration, 2,733 ms evidence, 1.6 ms checkpoint and revision revalidation, 2,235 ms identity work, 143,517 ms contract and history writes, 2.8 ms final receipt and version, 9,219 ms deferred checks and 22.2 ms commit. The run wrote nine canonical rows per new contract, including three aliases, and one additional evidence row per input. PostgreSQL attributed 461.5 MB of WAL to the assignment INSERT statements alone. The aggregate WAL insertion position advanced by 872.26 MiB. The database grew from 12.28 to 475.74 MiB, with 292.66 MiB in the sampled catalog indexes and 145.22 MiB in the assignment indexes.

The cluster's cumulative normal client-backend relation counters showed 73,653 buffer evictions, 232 MB read and 88 MB written by the initial sample. The checkpointer reported 32.6 MB of relation writes. These counters are cluster-wide snapshots and include bootstrap and seed work. The statement-level counters above attribute the narrower import costs. WAL insertion bytes and sampled WAL-write bytes describe different events and should not be treated as interchangeable.

The function counters reported about 13.65 s in row stamping, including 9.96 s in the publication-context check, and 4.31 s in identifier binding. These times overlap statement durations. They do not isolate exact index-maintenance time or network transfer. The primary writer uses one direct connection. There is no pool wait in these tests and no installed runtime snapshot cache.

The three 10K synthetic file probes measured warm read medians of 1.32 ms for 5.52 MB, 6.33 ms for read plus SHA-256, and 5.21 ms to read and inflate the corresponding 436 KB gzip file. The complete database-free validation took 146 ms on plain JSONL and 172 ms on gzip in the same profile. Normalization, exact decimal conversion, structural and semantic validation and deduplication share that parser measurement. It does not include network acquisition.

### Plan details

The PostgreSQL 18 unfiltered plan changed from a bitmap scan and hash join across specification rows to a keyed nested-loop sequence. The contract specification probe uses `contract_id` and effective range containment. Listing terms use `listing_id` and effective range containment. Lifecycle uses both `instrument_id` and `listing_key`. The scoped provider, expired contract and constituent lookups continue to use the effective and recorded predicates. Plan times include server execution and exclude client dispatch and serialization.

```text
Before: Bitmap Heap Scan on contract_specification, 100100 rows
        Hash Join with 1090 derivative candidates
        115.248 ms execution
After:  Index Scan on derivative_contract, 1090 candidates
        Index Scan on temporal contract specifications, 1090 probes
        Index scans on listing terms and lifecycle, 1090 probes each
        37.636 ms execution
```

The old and new 100K runs returned the same contract counts. The profiled provider identifier and constituent lookups completed in 2.67 ms and 0.23 ms on the server. Long-lived histories and unusually concentrated underlyings can change plan costs. The current read methods return reference facts and flag incomplete contracts through the existing eligibility predicates. Routing and other execution requirements remain outside reference data.

At 10K, a 71-row filtered chain took 3.00 ms and 1,361 shared hits warm. After the test evicted catalog relations from PostgreSQL's shared buffers, the same plan took 10.54 ms with 485 shared reads and 6.00 ms attributed to those reads. The OS page cache was still available. The warm reader connection reported one generic chain plan and no custom plans. The wide and filtered plans remain separately visible in the profile logs. [PostgreSQL buffer cache test functions](https://www.postgresql.org/docs/18/pgbuffercache.html)

## Reader matrix and incremental generations

The matrix uses one direct connection per reader and eight readers for a full publication. Four-second idle windows use 1, 8, 32 and 64 readers. Each reader is offered one scheduled request every 100 ms. The driver reports scheduler delay separately from dispatch-to-response time and counts missed intervals and query errors. The schedule runs independently of the publisher. A missed interval is counted and excluded from completed-request percentiles. The queries cover instrument, listing, provider, specification, filtered chain, expired history and constituents. Chain probes transfer all SQL columns and decode the first returned identifier. They omit application DTO construction and serialization.

In the first 10K matrix, the publisher backend consumed 12.09 CPU seconds during a 12.80-second publication. The Rust process consumed 0.66 CPU seconds during the surrounding sampling window. The sampler saw the writer active without a recorded wait 110 times and in file extension once. It observed no reader lock waits. This supports CPU-heavy publication plus client scheduling and reader work as explanations for the tail. Intermittent waits between samples remain possible.

The first 100K matrix used about 147.7 backend CPU seconds during a 157.2-second publication and about 7.4 CPU seconds for the Rust driver. The writer backend peak working set was 206 MiB and the Rust driver peak was 172 MiB. Backend working set includes shared memory mappings. The monitor recorded 1,321 active writer samples without a reported wait, 24 I/O waits and four lightweight lock waits. It saw no ordinary reader wait on the publication lock. A dispatched exact point request reached p99 between 1.52 and 1.81 ms across 1,798 observations per query. Including scheduled delay raised that to 16.5–16.8 ms. The first matrix recorded one missed constituent-request interval and no SQL errors or timeouts.

The first 100K matrix also showed a 128.57 ms p95 for the 10-row expired-history chain. The revised history query correlates lifecycle on both identity keys and bounds the matching specification to one temporal version. Its repeat dispatched p95 was 5.01 ms under publication with the same response size. The repeat publication took 159.06 seconds and held the writer lock for 154.21 seconds. Both matrix runs saw PostgreSQL work and occasional I/O waits without an observed reader lock wait.

| Prior Phase 1D-P 100K, eight readers during write | Samples | Dispatched p50 / p95 / p99 / max | Scheduled p99 |
| --- | ---: | ---: | ---: |
| Instrument UUID | 1,820 | 0.38 / 0.71 / 1.49 / 4.57 ms | 16.51 ms |
| Listing UUID | 1,819 | 0.37 / 0.76 / 3.99 / 7.80 ms | 16.28 ms |
| Provider identifier | 1,819 | 0.44 / 0.85 / 2.11 / 12.02 ms | 16.22 ms |
| Contract specification | 1,819 | 0.44 / 0.90 / 1.79 / 8.59 ms | 16.22 ms |
| Filtered chain, 45 rows | 1,819 | 4.07 / 6.73 / 12.82 / 116.45 ms | 21.85 ms |
| Expired history, 10 rows | 1,819 | 2.92 / 5.01 / 6.14 / 71.25 ms | 16.24 ms |
| Index constituents, one row | 1,819 | 0.41 / 0.79 / 1.39 / 6.82 ms | 16.57 ms |

The writer window completed 12,734 scheduled requests at 80 queries/s, with zero misses, SQL errors and timeouts. The idle windows ran after publication and returned a larger filtered chain of 111 rows. A second shorter idle sample at 64 connections before the historical query change had no misses and a 13.85 ms dispatched provider p99. Treat the final 64-reader tail as observed variability under load. The one-reader idle sample has only five or six observations per lookup.

| Prior Phase 1D-P 100K, no publication | Completed | Queries/s | Missed | Dispatched provider p99 | Dispatched filtered chain p95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 connection | 40 | 10.0 | 0 | 13.90 ms | 39.73 ms |
| 8 connections | 320 | 78.0 | 0 | 11.34 ms | 37.60 ms |
| 32 connections | 1,280 | 312.3 | 0 | 13.55 ms | 34.71 ms |
| 64 connections | 2,555 | 621.5 | 5 | 197.35 ms | 52.44 ms |

The reader windows show why a dispatch-only objective and an end-to-end objective must be tracked independently. The tested 45-row filtered response met its dispatch target during publication. The expanded 111-row operation exceeded 20 ms p95 at every idle concurrency level tested. The 64-connection run demonstrates a need for bounded admission and better queue observability before expanding the serving connection budget.

The 10K incremental sequence covered a full unchanged revision and 0.1%, 1%, 5% and 10% revisions. Facts changed lot or tick terms and, for options, strikes and operative expiries. It then inserted one contract, expired another, reused two identifier values and applied a same-effective revision correction. Older backdated corrections remain outside the current import contract.

| 10K generation workload | Time | Writer lock |
| --- | ---: | ---: |
| New full artifact with unchanged assertions | 3.82 s | 3.37 s |
| 0.1% changed | 119 ms | 104 ms |
| 1% changed | 199 ms | 176 ms |
| 5% changed | 594 ms | 555 ms |
| 10% changed | 1,070 ms | 1,008 ms |
| Introduction, expiry and token reuse | 177 ms | 159 ms |
| Same-effective correction | 101 ms | 87 ms |

Database size moved from 60.69 to 66.29 MB through these generations. The sampled index bytes increased from 31.62 to 34.82 MB. Vacuum and analyze on the four history tables took 469 ms and reduced estimated dead rows from 2,670 to 57 without deleting prior recorded facts. A repeat with the historical-chain change measured 662 ms for the same maintenance and 66.40 MB on disk afterward. This is a short synthetic history, and the results do not establish a long-term retention schedule.

## Index, write and cache boundaries

Permanent IDs and subtype/foreign-key constraints remain in place. Existing GiST exclusions continue to enforce non-overlap and current probes use those same indexes. Migration `0011` replaces the order of two identifier exclusions without adding another write-maintained index. A populated upgrade compares the full identifier row contents before and after replacement, and direct tests exercise both conflict predicates. The remaining composite indexes and child foreign keys have different access paths. In the critical workloads, parent keys are primarily looked up during insertion and parents remain stable, so broad child-index expansion has limited evidence. Reassess those indexes before adding large parent-side maintenance operations.

Exact JSONL decimal parsing continues to normalize each value before identity comparison. Native NSE audit price fields only require positive fixed-decimal syntax. That audit can validate the full value using byte checks and compute one raw-input checksum without constructing a decimal or hashing decoded CSV a second time. The raw archive checksum and the native layout tests preserve original bytes and findings.

Five warm offline runs of the supplied 40,897,807-byte NSE master improved from a 650.4 ms baseline median to 558.5 ms, about 221,348 rows/s. The Phase 1D report measured 608.3 ms on the same file. The final observed peak working set was 19.04 MiB. The native report retained the same SHA-256, 123,615 rows and missing-field counts. The source overlap still excludes 18 lot and freeze symbols, and the Nifty 500 constituent file still contains one invalid ISIN. Those gaps remain quarantined from real publication. [Source findings](PHASE_1D.md)

The test matrix uses dedicated connections and includes connection acquisition as a separate diagnostic. In the first 100K run a fresh SCRAM connection took 52 ms and an inventory count over all 100,100 contracts took 39 ms. These operations have separate costs and should use separate latency budgets. A serving layer would need its own connection budget and queue telemetry. A future cache should build from a consistent committed version, publish a fully constructed snapshot, reject older refreshes and retain the previous known version or fall back to PostgreSQL after a failed refresh. The database remains authoritative for exact and historical lookups.

Allocator rates, code-level CPU sampling, host-cold disk latency, production pool wait and runtime cache metrics remain unverified. PostgreSQL statement and function measurements identify the dominant work. The benchmark cannot isolate every trigger, check, WAL operation and index page update that occurs inside an individual INSERT. The authority and market lifecycle rules still await the source material identified in Phase 1D.

## Operating budgets and Phase 1E

**Proceed to Phase 1E engineering using the isolated, offline catalog.** The 100-contract update on the 100K catalog held the writer lock for 0.34 seconds in the operational matrix and 0.93 seconds in the statement profile. The synthetic cases verify cross-batch token reassignment, both historical time axes, atomic commit, exact replay, rejected conflicts and crash recovery. The interactive target still needs verification in the environment intended to serve customers.

| Workload | Initial operating budget |
| --- | --- |
| Routine catalog amendments | Use an initial two-second writer-hold objective for a single publisher applying about 100 changes at 100K catalog scale. The measured 1,000-row amendment took 1.64 seconds under lock and needs repeat sampling before increasing the routine budget. At 5,000 and 10,000 changes use the measured 5.59 and 8.69 seconds as planning observations for scheduled batches. Keep a complete revision in one atomic transaction. |
| Point lookups | Keep 10 ms end-to-end p99 as the deployment objective. Track server execution, dispatch-to-result time, scheduled-to-dispatch delay and complete elapsed time. The eight-reader desktop run measured 16.8 ms complete p99 for the provider lookup. |
| Filtered chains | Start with the measured 45-row response shape. The eight-reader 100K publication run measured 19.24 ms end-to-end p95. Different result sizes need separate budgets. |
| Full imports and reconciliations | Use supervised maintenance windows and serialize them with routine writers. The observed 144-second initial writer hold and 504-second full unchanged-snapshot hold exceed the 120-second wait limit of a competing reference writer. Keep exact replay available for recovery and reconcile the committed receipt after losing a connection. |

Real NSE publication still requires approved uses, authoritative field definitions, verified point-in-time crosswalks and a supervised target. BSE requires representative authorized files. Further tuning is justified if approved operations require frequent full resnapshots, normal-sized updates breach their budget, or a representative service measurement misses the interactive target. The synthetic initial load alone does not justify a generation rewrite, extra infrastructure or a new storage engine.

## Correctness and failure recovery

Formatting, Clippy with denied warnings, offline Rust tests and debug and release compilation passed. Isolated PostgreSQL passed 137 labeled checks, including all 132 earlier checks. SHA-256 comparison confirmed all first ten migration files are byte-for-byte unchanged. Migration 0011 passed fresh installation and populated upgrade. Benchmark workloads retained the permission checks, stable identities, exact decimal fields, provenance, both axes of history, complete subtype checks and atomic versioning.

Real PostgreSQL sessions tested lock timeout (`55P03`), statement timeout (`57014`), overlapping primary identifier rejection (`23P01`), a deadlock victim (`40P01`), a disconnected writer with uncommitted data, and a stale checkpoint (`40001`). Readers could not see the uncommitted write. The stale attempt began before the winning writer committed and then failed to overwrite the winner's checkpoint. Existing integration checks also exercise simultaneous identical imports and exact replay. Another test terminated the CLI after evidence staging and before it could acquire the publication lock. A fresh connection marked the interrupted run failed and reused the original staged artifact and evidence on retry. The retry committed one canonical index. Catalog publish retries remain explicit, with no automatic retry after an unknown commit result.

After the extended 10K workload, an isolated logical backup produced a 7,032,318-byte archive in 1.17 seconds. Restoration into another fresh database in the same temporary cluster took 4.15 seconds. The restored catalog matched the committed version, inventory counts and deterministic fingerprints of identifier and specification history. Point-in-time disaster recovery and runtime cache refresh failure remain outside this verification.
