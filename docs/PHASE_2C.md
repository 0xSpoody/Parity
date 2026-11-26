# Phase 2C — Incremental candles and market analytics

Parity consumes normalized market observations and maintains bounded in-memory OHLCV history, revisions and basic market statistics. Verification uses deterministic synthetic trades, price observations and PAR2 replay. Native provider verification and commercial data rights remain open.

## Completion checklist

- [x] Implement the source-scoped candle engine, session calendar, consumer bridge and bounded publication.
- [x] Record the approved phase-by-phase technology policy.
- [x] Record final Rust and isolated PostgreSQL regression results and artifact hashes.
- [x] Record final release traffic, operation, layout, SIMD and catalog measurements.
- [x] Record terminal endurance and recovery results.

## Engine and data contract

| Module | Responsibility |
| --- | --- |
| `analytics::calendar` | Versioned, explicit UTC session windows with authoritative trading-date labels and timeframe alignment |
| `analytics::candle` | Permanent series and candle keys, exact amounts, time quality, lifecycle, notices, basic statistics and historical storage boundary |
| `analytics::engine` | Single-writer aggregation, sharded consistent readers, bounded revision journal, explicit watermark and gaps |
| `analytics::stream` | Phase 2A normalized consumer bridge and bounded ingestion lane |

Bind each series to permanent instrument/listing IDs, provider/dataset/stream, method, calendar revision, session kind and evidence-backed specification identity. Price and quantity scales accompany the series rather than every row. Internally a dense process-scoped slot selects one of 64 reader shards. The adapter routes by the exact subscription lease. PostgreSQL and the runtime catalog stay off the per-observation path. A generation change requires an explicit reconnect with a newly resolved binding. Reused tokens or changed terms require a different series. Merely substituting a new binding or sending a delayed event from an earlier connection fails scope validation.

The trade methodology consumes only explicit incremental trades. Observed last-price candles count observations, including repeats, and use the observed sequence of values. Best bid/ask, daily quote extrema, depth and last-traded quantity do not become trades or interval highs and lows. Reference and index series have no trade count or volume. Provider-supplied history uses its own method and increasing source revisions. Local revisions apply separately and are visible to chart readers. Cross-source and cross-method joins are the consumer's explicit decision.

OHLC uses checked scaled `i64` prices. Trades validate listing tick and quantity step. Aggregate quantity uses checked `i128`. Volume carries an optional exact attributable quantity plus a completeness flag. An initial cumulative reading establishes a baseline without adding volume. A nonnegative difference is assigned to a timeframe only where both timestamps are in its bucket and its declared volume session and connection agree. A zero difference remains a known zero. Cross-bucket increases are published as unattributed volume. Existing larger windows can legitimately attribute the same movement when both endpoints fall inside them. A decrease in the same volume session is rejected and invalidates the baseline. Explicit new groups, dates, connection changes and continuity gaps establish new baselines. Observed quote volume stays partial, even when some differences can be attributed.

Basic statistics consume the current normalized quote and preserve supplied session open, high, low, previous close, cumulative volume and open interest. Absolute change is exact in widened integers. Percentage change is exposed as an exact ratio of change to strictly positive previous close, with formatting left to consumers. A breadth calculation accepts one item per member of a caller-declared universe and counts stale, absent or uncomparable members as unavailable.

Normalized input preserves exchange, provider and reception times plus local monotonic timings. Each series selects exchange only, exchange with provider fallback, or exchange/provider with explicit reception fallback. The resulting candle carries the weakest time quality of its constituents. For equal timestamps, earlier connection epochs and then sequence/arrival numbers determine open and close. Epoch ordering is independent of random connection IDs. The bridge uses a local ordinal on unsequenced inputs. The raw connection/number identity deduplicates replayed sequenced observations within retained evidence. Equal prices in distinct unsequenced observations remain distinct. Watermarks use source time. Benchmark latencies use `Instant`.

### Calendar and lifecycle

Sessions are supplied as half-open open/close intervals in UTC with venue-local trading dates. The schedule producer is responsible for timezone conversion, holidays, early closes, special sessions, phase boundaries and authoritative revisions. The offline fixtures are synthetic. Supported fixed periods are 1, 5, 15 and 30 seconds, 1, 3, 5, 15 and 30 minutes, and 1, 2 and 4 hours. They anchor at each session window's open. A break splits periods. The last candle can be clipped at close. Daily windows group the same declared trading date and phase across breaks. Weekly windows use the local trading-date ISO week and monthly windows use the local calendar month. A truncated supplied calendar marks weekly/monthly windows incomplete. A configured source floor can prohibit small periods. Phase 2C does not project holiday dates from venue rules.

An explicit watermark completes quiet series without waiting for a new tick. After the allowance, an interval is final under that policy. Finality still permits evidenced revisions. A reliable trade interval can report complete only with a continuous source coverage declaration, exchange timestamps and no known gaps. Empty periods are sparse. Query metadata distinguishes a closed interval, a covered interval with no trades, an interval without observations, missing history and declared gaps. No carry-forward prices or fabricated volume are emitted.

Ordinary accepted changes are constant work per configured timeframe, plus bounded journal and amortized registration/state storage costs. The writer stages edits before committing all timeframe values under one shard lock. The retained journal and its deduplication set are bounded. Late insertions, edits and deletions rebuild affected candles from sorted evidence, including a cumulative edit's affected successor. Removing the sole observation emits a tombstone. Out-of-window edits are reported, and incomplete evidence marks affected retained history unresolved when the interval can be identified. If the event identity has already been evicted, the host can supply the unresolved range explicitly or replay permitted history. No incremental method can infer a removed extreme from OHLC alone.

The default limits admit up to 512 active series, four timeframes per series, 512 candles per timeframe, 1,024 retained inputs, 32 gap entries and 1,024 rows per page. The event-time finality allowance is two seconds and the requested correction horizon is five minutes. Correction evidence may expire sooner when the journal fills. The state admission estimate and publication queue allowance are bounded. Calendar ownership, subscriber queues, immutable query copies, temporary correction work and allocator overhead also need host-level budgets. Large catalog sizes alone do not allocate candle histories.

### Chart access and publication

`Reader` exposes the latest candle, configured timeframes, latest N and bounded keyset range pages. Each page contains chronological data, a common series edition, revision, gap and quality metadata, and a stale indicator. Pages are copied under a shard read lock. A change invalidates an old pagination cursor. Callers can restart a query or use a separately published immutable snapshot for wide backfills. A source-aware age check and explicit gaps report staleness. Future chart viewport requests can load bounded ranges and use larger configured timeframes while preserving highs, lows and quantities. The current path uses row batches without a renderer.

Subscribe to the bounded notice lane, read a current snapshot and correlate revisions before continuing with deltas. The transport-independent notices cover active, completed, corrected, tombstone, gap, stale and reset. Active display updates can be superseded by a newer snapshot. Required completed records and corrections need reliable sequencing or replay. Any full queue makes the lane discontinuous and exposes a sticky loss signal. The current writer continues updating shared state. A consumer must resnapshot or replay before trusting subsequent notices. Ingress continuity checks are separate. On input loss, the host closes the affected lane and signals a gap before admitting its replacement. Read concurrency uses shard-local locks. Correction and wide query costs contend with the corresponding shard, so callers should bound page size and the rate of expensive requests.

An in-process host registers each `SeriesConfig` and attaches its `SeriesId` to the normalized subscription in `Bridge::route`. It can apply `Update` inline or pass it through `update_channel` to a dedicated writer. It advances the source watermark on a timer, marks declared disconnect or overflow intervals using `Analytics::gap`, replaces the binding on verified reconnect, and calls `stop` during shutdown. Market-data drop counters or change-of-generation notifications are control inputs the host must propagate. The analytics engine does not infer a provider gap from silence alone. Readers use the configured age check as well as the explicit stale flag.

### Historical storage

`HistoricalStore` accepts a batch of stable `(CandleKey, revision)` records and tombstones and supports bounded ranges. A future implementation must acknowledge only after its documented durability point, preserve idempotency across retries and restore the writer's revision checkpoint on restart. Keep correction evidence and replay authorization explicit. A storage outage may stall a durable consumer or force recovery from authorized history, while the in-memory writer remains independently bounded. This phase adds no database or external process. [Historical storage evaluation](MARKET_DATA_STORAGE.md)

## Release measurements

Run the harnesses from the repository root. Use separate labels for new measurements. The PowerShell wrapper records release test logs, exit codes, process memory, private bytes, handles and CPU samples under `target/phase-2c`. The 120-second workload periodically flushes progress. Keep protocol or native inputs out of these synthetic tests.

```powershell
powershell -NoProfile -File scripts/measure-candles.ps1 -Workload traffic
powershell -NoProfile -File scripts/measure-candles.ps1 -Workload operations
powershell -NoProfile -File scripts/measure-candles.ps1 -Workload kernels
powershell -NoProfile -File scripts/measure-candles.ps1 -Workload catalog
powershell -NoProfile -File scripts/measure-candles.ps1 -Workload endurance -EnduranceSeconds 120
```

Phase 2C uses an AMD Ryzen 7 8845HS Windows 11 x64 workstation with 15.3 GiB of RAM and Rust 1.99.1. The release traffic fixture builds a flat binding universe of 10K, 100K or 250K and activates 256, 1,024 or 4,096 series respectively. The simultaneous catalog replacement fixture uses the actual Phase 1G projection. In the traffic run, 85% of observations target the hottest 1% of active series. About half of each universe is trade-derived and the rest is quote-derived. The one-timeframe case uses one-second candles. The three-timeframe case uses one, five and 15 seconds. Offered traffic has an open-loop schedule with a producer that releases groups at 200 µs boundaries. A late producer keeps the original deadlines. The writer and quote reader run on separate threads. The reader tests one hot series. The queue bounds 8,192 updates and stops admitting data after its first rejection. The report includes every refused observation and counts applied observations that missed a 1 ms scheduled deadline independently of sampling.

Operation timings and traffic percentiles use nearest rank. A reported P99.9 uses at least 1,000 samples. A percentile does not eliminate individual scheduler outliers. Working set and private bytes are sampled from the test process. Samples omit transient traffic outside their intervals and do not count individual allocations. CPU seconds include kernel and user time and can exceed wall-clock seconds on multiple threads.

### Scheduled throughput and latency

| Catalog | Active | Frames | Offered/s | Applied/s | Rejected | Missed 1 ms | Queue peak | Apply P99 µs | Scheduled P99 µs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 256 | 1 | 10,000 | 10,000 | 0 | 991 | 368 | 8.7 | 17258.5 |
| 10,000 | 256 | 1 | 50,000 | 50,000 | 0 | 164 | 170 | 3.9 | 261.4 |
| 10,000 | 256 | 1 | 100,000 | 99,999 | 0 | 1,934 | 219 | 2.7 | 962.0 |
| 100,000 | 1,024 | 3 | 10,000 | 10,000 | 0 | 8 | 14 | 31.2 | 179.2 |
| 100,000 | 1,024 | 3 | 50,000 | 49,999 | 0 | 2,369 | 1,809 | 4.9 | 21058.4 |
| 100,000 | 1,024 | 3 | 100,000 | 99,999 | 0 | 4,572 | 3,263 | 5.2 | 17940.3 |
| 250,000 | 4,096 | 3 | 10,000 | 10,000 | 0 | 5 | 14 | 47.6 | 181.1 |
| 250,000 | 4,096 | 3 | 50,000 | 49,999 | 0 | 195 | 120 | 10.3 | 336.4 |
| 250,000 | 4,096 | 3 | 100,000 | 99,998 | 0 | 60 | 100 | 6.0 | 340.0 |
| 250,000 | 4,096 | 3 | 500,000 | 499,600 | 0 | 0 | 288 | 3.0 | 409.6 |

The traffic runner peaked at 109.7 MiB, including the binding vector, with 19.89 sampled process CPU seconds over 19.11 wall seconds. Each sustained cell used two seconds of scheduled data. The burst offered 125,000 observations in 250 ms. The direct candle stage excludes network and external storage. The scheduled distribution includes producer delay and queue wait.

| Stage | 250K at 100K/s, µs | Samples | 250K at 500K/s, µs | Samples |
| --- | --- | ---: | --- | ---: |
| Producer schedule to reception | 103.5 / 190.2 / 241.5 / 740.8 / 1,064.4 | 28,572 | 108.4 / 193.3 / 199.3 / 316.0 / 434.3 | 17,858 |
| Queue wait | 18.0 / 55.0 / 123.1 / 400.7 / 905.5 | 28,572 | 58.4 / 166.7 / 304.9 / 501.7 / 562.1 | 17,858 |
| Candle application | 1.2 / 3.4 / 6.0 / 53.5 / 263.5 | 28,572 | 0.8 / 1.9 / 3.0 / 42.9 / 207.7 | 17,858 |
| Reception to application | 19.5 / 57.9 / 125.7 / 402.1 / 908.9 | 28,572 | 59.4 / 168.1 / 307.8 / 503.8 / 563.5 | 17,858 |
| Scheduled end to end | 126.5 / 202.0 / 340.0 / 828.7 / 1,068.2 | 28,572 | 175.2 / 275.1 / 409.6 / 584.2 / 629.4 | 17,858 |
| Concurrent latest candle read | 0.4 / 1.0 / 1.4 / 52.7 / 153.7 | 1,415 | 0.4 / 0.9 / 1.9 / 68.8 | 175 |

Timing columns with 1,000 or more samples show P50 / P95 / P99 / P99.9 / maximum. Smaller samples omit P99.9. A separate run during concurrent build activity reached 13.36 ms scheduled P99 in the 100K-catalog, 100K/s case. Its writer still applied all 200,000 inputs. Desktop queue wait and scheduler delay materially affect tail behavior.

### Individual operations

| Operation | One timeframe, µs | Three timeframes, µs | Samples per case |
| --- | --- | --- | ---: |
| Ordinary application | 0.3 / 0.4 / 1.5 / 20.1 / 46.5 | 0.6 / 1.2 / 2.4 / 31.7 / 60.5 | 3,000 |
| First input in bucket | 0.3 / 0.5 / 1.8 / 16.6 / 64.0 | 0.6 / 1.4 / 4.2 / 16.0 / 39.5 | 1,500 |
| Latest read | 0.1 / 0.4 / 0.6 / 1.0 / 1.1 | 0.1 / 0.3 / 0.5 / 0.8 / 1.2 | 1,000 |
| 1,000-candle page | 103.8 / 170.9 / 258.7 / 370.6 / 407.2 | 36.3 / 133.3 / 188.2 / 273.0 / 381.4 | 1,000 |
| Journal rebuild | 167.4 / 276.8 / 430.4 / 511.4 / 514.4 | 104.5 / 203.3 / 262.4 / 433.9 / 471.5 | 1,000 |
| Update and publication handoff | 0.4 / 0.6 / 0.8 / 1.6 / 3.1 | 0.6 / 0.8 / 0.9 / 1.0 / 7.3 | 2,000 |
| Current quote and statistics | 0.1 / 0.2 / 0.2 / 0.3 / 7.0 | 0.1 / 0.2 / 0.2 / 0.2 / 0.2 | 3,000 |

The isolated one-frame and three-frame application cases met their 2 µs and 10 µs P99 objectives. Concurrent scheduling and locking can exceed those budgets. The isolated latest query remained under 1 µs P99, and the 1,000-row copy met 1 ms P99 in both cases. A cold page, a contended shard and a larger request require separate budgets. Corrections are the highest internal operation cost because they sort and recompute retained contributions. The ordinary path never scans the candle history.

### Catalog replacement during updates

The actual 250K runtime projection rebuilt and installed in 3.61 s, including a 1.4 µs atomic swap. A separate candle writer applied 6,504,777 trades to two timeframes during the test. Its direct application P50 / P95 / P99 / maximum was 0.5 / 0.8 / 1.1 / 4,239.7 µs across 25,410 samples. Peak process working set was 685.3 MiB, including old and candidate catalogs. The old generation was reclaimed when the deliberate reader pin was released. The recycled token resolved to a different canonical target and could not update the prior candle series.

### Layout and vectorization

The layout experiment applies identical operations to 250,000 rows, with six exact integer fields per row and a 12 MB payload in each representation. It verifies equality after randomized updates and compares whole-row retrieval, column scans and a 30-row moving-sum kernel with widened integer intermediates. The SIMD path uses the safe test-only `wide` API and verifies signed extrema and the scalar tail. The release library has a portable scalar path. [wide signed vector API](https://docs.rs/wide/1.7.1/wide/struct.i64x4.html)

The aligned hierarchy experiment runs the same 150,000 ordered synthetic trades through individual 1/5/15-second buckets and through one-second buckets followed by exact rollups. It checks full output equality. The comparison excludes late corrections, volume-baseline uncertainty, heterogeneous trading sessions and live partial-larger-window publication. Those conditions favor independently updated production frames because changes can be applied within each frame's own evidence and completeness boundaries. A delegated hierarchy may suit bulk history when child alignment, order, provenance and completeness are all evidenced.


The writer retains AoS records and per-series circular histories. Random multi-field updates and row retrieval favored AoS. SoA remains useful for repeated numerical scans after projection. Converting the full 250K-row collection itself cost milliseconds. Keep client column vectors as an external projection until a representative viewport workload justifies them.

| Synthetic kernel | Portable P50 / P95 / P99 / max (µs) | AVX2 build P50 / P95 / P99 / max (µs) | Samples |
| --- | --- | --- | ---: |
| AoS 100K random updates | 745.7 / 1,377.3 / 2,340.5 / 2,340.5 | 324.4 / 1,196.5 / 1,409.3 / 1,409.3 | 40 |
| SoA 100K random updates | 1,476.9 / 2,946.9 / 3,137.2 / 3,137.2 | 958.9 / 2,232.1 / 4,149.6 / 4,149.6 | 40 |
| AoS min/max | 279.8 / 795.1 / 1,100.6 / 1,260.8 | 251.0 / 471.8 / 580.9 / 588.4 | 120 |
| SoA scalar-source min/max | 343.2 / 377.1 / 428.7 / 469.0 | 58.7 / 80.7 / 115.4 / 138.5 | 120 |
| SoA explicit signed SIMD | 344.2 / 490.6 / 549.6 / 818.6 | 108.7 / 115.4 / 162.0 / 196.6 | 120 |
| AoS copy 1,000 rows | 1.1 / 1.5 / 1.7 / 34.2 | 1.1 / 1.3 / 1.4 / 33.8 | 1000 |
| SoA reconstruct 1,000 rows | 3.1 / 3.4 / 4.9 / 31.9 | 3.1 / 4.7 / 5.3 / 28.2 | 1000 |
| AoS moving sum | 321.8 / 508.0 / 712.1 / 712.1 | 539.3 / 684.5 / 968.4 / 968.4 | 50 |
| SoA moving sum | 257.2 / 317.4 / 407.2 / 407.2 | 241.7 / 371.3 / 610.2 / 610.2 | 50 |
| AoS isolated close field patch | 0.0 / 0.6 / 1.2 / 3.0 | 0.0 / 0.4 / 0.8 / 1.7 | 1000 |
| SoA isolated close field patch | 0.0 / 0.1 / 0.1 / 1.5 | 0.0 / 0.1 / 0.1 / 2.1 | 1000 |
| Full AoS to SoA conversion | 5,075.8 / 8,237.8 / 38,836.5 / 38,836.5 | 3,957.1 / 8,102.0 / 9,159.1 / 9,159.1 | 40 |
| Independent aligned bars | 1,762.8 / 2,170.2 / 2,310.2 / 2,310.2 | 1,803.7 / 2,932.8 / 3,769.1 / 3,769.1 | 50 |
| Hierarchical aligned bars | 1,037.8 / 1,596.2 / 1,895.8 / 1,895.8 | 915.1 / 1,903.7 / 2,005.3 / 2,005.3 | 50 |

In the AVX2 build, the scalar-source column scan had the lower median and P99. Enabling the instruction set allows compiler auto-vectorization in the scalar-source version, and the experiment does not isolate the resulting instruction mix or hardware cache counters. The explicit SIMD experiment adds no production dependency or custom unsafe code. Retain the portable scalar implementation and revisit a columnar/vector path only for a concrete bulk query.

To reproduce the AVX2 comparison on compatible hardware, use a separate target directory with `RUSTFLAGS=-C target-feature=+avx2` and run the `kernels` workload. The portable run uses the default target flags.

### Endurance and recovery

The final test completed **120.36 seconds** with 28,800 inputs, 60 successful corrections, 30 binding-generation changes, two session windows and 43,539 concurrent quote reads. A deliberately stalled eight-message consumer received eight messages and reported 88,276 missed downstream notices. The writer kept processing and its existing reader reported stale after shutdown. This test is a scaled simulation with one active series, three timeframes and an accelerated market clock. It is distinct from the Phase 2B 30-minute network fixture.

Application latency was 0.9 / 1.7 / 7.5 / 33.5 / 273.5 µs for P50 / P95 / P99 / P99.9 / maximum, across 9,600 samples. The peak working set was 5.29 MiB. Median working set was 4.92 MiB in the first 30 samples and 5.10 MiB in the last 30. Median private bytes in those windows were 1.17 and 1.23 MiB. The maximum handle count was 74. Sampled process CPU time was 1.08 seconds. The workload showed bounded residency, with timer sleeps dominating wall time. This run does not establish a production soak or the behavior of a larger native catalog.

The first smoke test hit the journal limit and returned insufficient retained evidence for a correction. The fixture had also left its reader spinning on a writer panic. Both issues were addressed in the test harness by sizing the journal for its planned evidence and stopping and joining the reader during unwinding. The corrected smoke and final endurance each reported a terminal successful exit.

## Verification

- `cargo fmt --all -- --check`, Clippy with warnings denied, and locked offline debug and release builds passed.
- All 47 standard Rust checks passed. Nine analytics integration tests include deterministic PAR2 replay, a seeded sorted-trade oracle, removal and reinsertion of extrema across three timeframes, exact cumulative attribution, quote/trade separation, equal-time reconnect ordering, calendar breaks and boundaries, bounded queues, stale reads and concurrent pagination. The additional SIMD equivalence test checks signed extremes, empty input and partial vector tails.
- All 167 PostgreSQL labels matched Phase 2B. The launcher used disposable loopback databases. All 14 migration files and 50 original source artifacts matched the earlier SHA-256 inventory. There is no new database migration.
- Historical opt-in Instrument Master performance cases were outside this pass. There was no native feed, commercial provider history, client renderer or historical store deployment. No production refresh cost or allocator-level rate is claimed.

## Operational limits and next evaluation

The native provider pilot still needs appropriate account access, fresh identity crosswalks and separate commercial use rights. BSE remains gated. NSE currency and commodity masters, MCX member-master dependencies, the 504-second derivative reconciliation workload, the earlier provider-resolution latency limit and overlapping catalog memory remain open. Using Kite last-price images cannot reproduce an exchange trade stream. The phase's synthetic performance applies to the documented host, workload and timing boundaries.

Recommended Phase 2D experiment uses the same scoped candle snapshots, active updates, completed candles, tombstones and gaps over each transport and encoding candidate. Include historical bootstrap, reconnect or loss requiring resnapshot, a slow subscriber, bounded frame sizes and a correction-heavy batch. Compare exact decoded outputs, bytes per observation, CPU and allocations, client latency with scheduled times, reconnect/recovery time, and operational complexity. Test reliable delivery of completed revisions separately from coalescing of replaceable active display updates. [Technology evaluation decision](decisions/0004-evidence-based-technology-evaluation.md)
