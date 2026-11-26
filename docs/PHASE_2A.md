# Phase 2A — real-time market-data engine

Parity can process deterministic synthetic live-style traffic and replay a local synthetic capture. The engine maintains source-scoped quotes and depth, validates exact prices and quantities, and exposes continuity and freshness to readers. Native market-data connectivity and access verification belong to the proposed Phase 2B pilot.

## Design and module boundaries

| Module | Responsibility |
| --- | --- |
| `market_data::adapter` | Feed authentication requirements, transport and decoding contracts, subscription acknowledgments, limits, reconnect backoff and exact Phase 1G catalog bindings |
| `market_data::model` | Normalized observations, capabilities, sequence scope, precision, clocks, permanent identities, session handles and consumer contract |
| `market_data::engine` | One writer per source lane, scoped sequencing, current state, application timestamps, health, freshness and reader snapshots |
| `market_data::book` | Aggregate price levels, bounded snapshots and incremental price-level validation |
| `market_data::pipeline` | Bounded frames, ingress queue with continuity signaling and independent bounded downstream sinks |
| `market_data::synthetic` and `parity-market-data` | Synthetic input, bounded PAR2 decoding and replay, source faults, digest consumer and release workloads |

`Transport` defines connection and credential scope, subscription and unsubscription, session-local acknowledgments, bounded deadline-aware receive, heartbeat, snapshot requests and close. A decoder borrows the frame and the adapter normalizes it into a typed Rust event. Native adapters will own protocol authentication, backoff scheduling, dispatch mapping, snapshot requests and normalization policy. The local fixture transport accepts synthetic authorization only. The fixture session replays explicit disconnect and reconnect records, and the fixture generates its own periodic snapshots. It exercises the same engine recovery rules.

Market-data route capabilities and execution authority are separate. The engine carries permanent Parity instrument and optional listing UUIDs. In-process handles combine a dense slot, a subscription revision and a connection UUID. A queued frame keeps its receiving connection context. Reconnect, unsubscription and replacement prevent stale handles from addressing newly bound data.

### Catalog binding

On subscription, `bind_catalog` checks a market-data route with the authorized provider, the registered namespace and scope, the exact token and optional series, and any venue and segment filters. The catalog checks target validity, provider availability and contract expiry. The binding copies identity, applicable tick and quantity step, scales and the effective range. For an unlisted benchmark, commodity reference or currency pair, `bind_catalog_reference` requires explicit verified precision and a provider mapping. An adapter rejects ambiguous, unknown, unavailable, expired or incomplete mappings and records the reason at admission.

The copied binding carries the generation UUID and durable publication version. A monotonic deadline incorporates the host's age budget and the next scheduled effective transition, even if the publication version stays unchanged. The host checks catalog health while serving an active lane and stops or rebinds the lane when refresh fails, the generation changes, or the deadline is reached. `verify_catalog` permanently invalidates a mismatched lane, including its reconnect path. Rebinding uses fresh catalog lookups and a new processing context. Historical token assignments remain queryable by effective and recorded time in PostgreSQL. Current subscriptions use the applicable assignment when established. Neither the engine nor its quote readers retain an `Arc<Catalog>` or issue SQL queries on tick application.

### Event and financial semantics

| Event family | Interpretation |
| --- | --- |
| Trade | An explicit trade observation with a positive incremental size. Updates the last observed trade price. Trade count and size come from this event family. |
| Last price | A price observation that can arrive independently of a trade. |
| Best bid/ask and quote snapshot | An independent top-of-book update or an authoritative quote baseline with optional last, bid, ask, cumulative volume and open interest. |
| Depth snapshot and update | The complete declared fixed-depth view or supported full aggregate depth. Updates are absolute quantities at price levels. Zero deletes an existing level. |
| Volume and open interest | Independent exact observations. Cumulative volume can remain unchanged or increase within a continuous session. An authoritative recovery starts a fresh baseline. Open interest may rise or fall and zero is meaningful. |
| Statistics, trading session and status | Opens, highs, lows and previous closes are supplied observations. A change in trading date or explicit new session resets session state. Instrument status belongs to the listing state and market status belongs to the connection lane. |
| Connection and recovery | Heartbeat, market status, disconnect and reset are controls. Health reports connection and continuity, and readers can query whether a subscription needs a snapshot. |

Prices and strikes use the applicable price scale. Quantities, trade sizes, level sizes, cumulative volume and open interest use the adapter-verified quantity units and scale. Runtime strike terms stay in the exact Phase 1G catalog. Decimal coefficients are parsed and rescaled with checked integer arithmetic. Signed `i64` units, scales from 0 through 18, and instrument-specific positive tick and quantity step define the hot-path envelope. Negative prices are representable. The engine checks grid alignment, overflow, excess scale, negative quantities and invalid depth. Missing values use `Option` and zero remains distinguishable. Real contracts that exceed the scaled `i64` envelope will need a measured representation change or an explicitly verified alternative scale.

An event carries an explicit trading date, optional exchange and provider times, local UTC and monotonic reception, and monotonic normalization. The engine records monotonic application time with the committed view. Local latency uses `Instant`. Timestamp age, future skew, assignment validity and previous accepted source time are checked without inventing missing exchange facts. Sequence order can be stream-wide, per subscription or absent. An incremental depth capability requires an explicit sequence scope. Providers with separate clocks, reset windows or legitimate out-of-order fields require a verified adapter policy before onboarding.

## Sequencing, recovery and backpressure

- Duplicate sequence values and backward sequence values are rejected. A missing mandatory sequence disconnects the lane. A stream gap invalidates all affected subscriptions through an epoch. A per-subscription gap invalidates that subscription. A loss-sensitive late trade or depth update and an invalid sequenced update can also invalidate state. Invalid or oversized frames fail at the ingress boundary.
- Depth requires an authoritative snapshot. Bids descend and asks ascend, levels must be unique and on the tick grid, and crossed books are rejected. A locked top is accepted. Snapshots are limited to 64 levels per side and incremental packets to 16 changes. Delta validation uses bounded scratch space before committing. Fixed-depth feeds use their declared snapshot semantics. The writer suppresses stale views until a fresh snapshot restores the affected subscription. The host can inspect `recovery_needed` and invoke the adapter snapshot request. There is no speculative delta replay. Trade continuity remains lost after book recovery when a gap occurred.
- A heartbeat timeout makes the lane stale. Reconnect uses capped exponential backoff with jitter, a new connection UUID, reset sequences and explicit subscription restoration. Graceful closure drains accepted frames on a healthy queue. An old lane's overload signal cannot stop a new connection. The default time budgets are 5 seconds for a quote, 30 seconds for source age, 1 second for future skew and 10 seconds for heartbeat timeout. Last price, best bid/ask and book freshness are tracked independently.
- A bounded ingress queue defaults to 8,192 frames in the CLI and allows at most 65,536. Any overflow explicitly fails that lane and discards queued frames with a counter. A full downstream queue marks that sink discontinuous without blocking or making the current quote unhealthy. Trades and incremental depth are loss-sensitive. Phase 2A coalesces zero event classes. A future display consumer could sample the latest quote, while durable consumers must reconcile a gap using an authorized replay path where available.
- The common update writes to one of 64 state shards. The writer owns dense subscription state. A quote read copies one value from its shard. A requested book read copies only its bounded levels. The default lane allows up to 300,000 subscriptions and 16,384 allocated books, with lazy allocation and bounded modification work. A reader can retain the quote-state allocation for its lane, so the host must bound the number and lifetime of retired lanes and readers. Benchmark results below identify when partitioning or changing the snapshot strategy warrants investigation.

Metrics cover subscription count and connection, source continuity and catalog version, decode and normalization rejects, unknown dispatches, sequence anomalies, recovery time, downstream loss and queue high-water marks. Readers can inspect per-field freshness. The synthetic harness emits aggregate counts and timing distributions without per-tick logging. A future host should export these metrics and register failed subscription bindings there. No public metrics endpoint is configured.

### Downstream and historical storage

`Consumer` receives the exact immutable observation, its binding and application time. The host can hand off a bounded owned record to a consumer for candles, statistics, options inputs, alerts, distribution, history or valuation. A consumer with risk implications needs its own freshness, entitlement and continuity checks. Persist permanent IDs, source, event and reception times, trading date, sequence provenance, precision and adjustment policy when the use rights allow it. Historical writes or reprocessing run outside the market writer and outside the PostgreSQL transaction that publishes reference facts. The retention and replay guarantees of future historical sinks need independent validation. [Historical storage evaluation plan](MARKET_DATA_STORAGE.md)

## Running the fixtures

```powershell
cargo build --locked --offline --release
target/release/parity-market-data synthetic --instruments 250000 --rate 100000 --events 200000 --paced --reader
target/release/parity-market-data synthetic --instruments 250000 --rate 100000 --events 2000000 --paced --reader --sample-every 23
target/release/parity-market-data synthetic --instruments 250000 --rate 500000 --events 125000 --paced --reader
target/release/parity-market-data synthetic --instruments 250000 --rate 500000 --events 1000000 --sample-every 32
target/release/parity-market-data synthetic --instruments 10000 --rate 500000 --events 50000 --paced --queue 1 --expect-overload
target/release/parity-market-data capture --instruments 128 --rate 100000 --events 40000 --duplicate-every 317 --gap-every 587 --disconnect-every 1911 --output target/parity-phase-2a.capture
target/release/parity-market-data replay --instruments 128 --file target/parity-phase-2a.capture
$env:PARITY_MARKET_CATALOG_ROWS = '250000'
cargo test --locked --offline --release --lib runtime::tests::market_catalog_workload -- --ignored --exact --nocapture
```

Use a new capture path. PAR2 stores synthetic payload bytes in receipt order with relative scheduling offsets. Replay can use original pacing with `--paced` or run unpaced. Repeated replay compares applied observations and their digest on the same build. Local diagnostic timing and actual application timestamps vary. The format limits records to 256 bytes and captures to 20 million records or one hour of relative time. A future production capture requires a separate permission and operational review. `--seed`, `--hot-share`, `--trade-share`, `--depth-every`, `--duplicate-every`, `--reorder-every`, `--gap-every` and `--disconnect-every` define the workload and injected faults.

## Performance

The reference machine was a Windows 11 x64 laptop with an AMD Ryzen 7 8845HS (8 cores and 16 logical processors), 15.3 GiB reported RAM and Rust 1.99.1 in release mode. The load generator, writer and optional quote reader each run on a separate thread. The reader repeatedly reads the same hot slot and sleeps for one millisecond between reads. The producer generates a fixed per-message schedule, dispatching at the end of each 200 µs interval. A late producer continues the original schedule. Calls that were never admitted or applied appear in counters rather than disappearing from the workload. Percentiles use nearest rank and include accepted observations sampled at approximately one in seven, or one in 23 in the 20-second run. The maximum is the maximum of sampled observations.

Seed 88 delivers about 85% of ordinary traffic to the hottest 1% of instruments. On listed instruments roughly 25% of ordinary observations are trades, with the rest top-of-book quotes. Indices emit last-price observations. The synthetic universe includes equities, indices, equity futures, equity options, commodity futures, currency futures, ETFs and interest-rate futures with distinct example price and quantity grids. Every 16th frame schedules a single hot instrument's two-level-per-side depth, with a full snapshot every eighth depth operation. Heartbeats are included in offered frame counts. The small books exercise sequencing under live load. Large ladders, broader book cardinality and long native sessions need their own measurements.

### Timing boundaries

| Metric | Interval |
| --- | --- |
| Scheduling delay | Original per-frame due time to actual local reception, including deliberate batching and host scheduling |
| Queue wait | Local reception to decoder entry, including copying and queue wake-up |
| Decode and normalization | Wire decoding, followed by dispatch-slot lookup and checked conversion into normalized units |
| State application | Normalization completion through the update in the locked shard |
| Reception to application | Actual local reception to committed current state |
| Scheduled end to end | Original per-frame due time to committed current state |
| Downstream handoff | Post-application callback for the in-process digest consumer |
| Provider resolution | Scoped catalog lookup and precision binding on the subscription path, measured separately |

The local fixture contains no network, SQL query or historical-write time. The scheduled distribution includes delay before and after dispatch. Percentiles are calculated over complete per-frame observations and cannot be added across rows. Process CPU is user plus kernel time divided by process wall time, expressed as a percentage of one logical CPU. Peak memory is the Windows process peak working set. Approximate engine and catalog bytes estimate live storage and exclude kernel and allocator overhead. Allocation rate was unavailable without allocator instrumentation.

### Load and burst

The two-second matrix uses each combination of 10,000, 100,000 and 250,000 subscriptions and an offered rate of 10,000, 50,000 and 100,000 frames/s. Set `--events` to twice the rate to reproduce it. The 500,000-frame/s stress case offers 125,000 frames across 250 ms. The 20-second run checks whether queueing and scheduling tails persist over a longer interval.

| Subscriptions | Offered frames/s | Applied/s | Reception P99 (µs) | Scheduled P99 (µs) | Quote read P99 (µs) | Queue peak | CPU | Peak MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 10,000 | 9,995 | 2,832.4 | 5,094.6 | 1.4 | 120 | 98.5% | 17.3 |
| 10,000 | 50,000 | 49,985 | 172.8 | 325.5 | 1.1 | 80 | 107.9% | 18.5 |
| 10,000 | 100,000 | 99,947 | 195.1 | 326.8 | 0.9 | 140 | 109.1% | 19.9 |
| 100,000 | 10,000 | 9,992 | 272.9 | 360.9 | 1.1 | 18 | 98.3% | 90.6 |
| 100,000 | 50,000 | 49,959 | 1,491.3 | 1,707.8 | 1.4 | 300 | 109.8% | 90.7 |
| 100,000 | 100,000 | 99,979 | 249.7 | 384.8 | 1.2 | 117 | 105.5% | 91.0 |
| 250,000 | 10,000 | 9,996 | 189.8 | 282.8 | 3.2 | 20 | 104.5% | 199.8 |
| 250,000 | 50,000 | 49,981 | 238.6 | 401.9 | 2.4 | 240 | 108.4% | 199.4 |
| 250,000 | 100,000 | 99,943 | 888.2 | 1,178.0 | 1.6 | 860 | 109.4% | 200.9 |
| 250,000 | 500,000 burst | 498,579 | 199.7 | 311.5 | 0.7 | 300 | 111.6% | 200.4 |

All ten runs processed all offered data frames with zero ingress rejects, discards, coalescing and downstream loss. The two-second runs each generated four heartbeat controls, and the burst generated one. The unpaced, single-threaded capacity run applied 999,996 updates in 0.756 seconds (1.322 million/s), at 198.2 MiB peak. It bypasses the ingress queue and concurrent reader and measures the fixture's direct application path.

The following distributions are in microseconds, written as P50 / P95 / P99 / sample maximum. The separate live-scale depth costs here apply to two-level-per-side books.

| Stage | 250k subscriptions at 100k frames/s, 2 s | Samples | 250k subscriptions at 500k frames/s, 0.25 s | Samples |
| --- | ---: | ---: | ---: | ---: |
| Scheduling delay | 104.7 / 190.3 / 252.6 / 4,983.1 | 28,571 | 114.6 / 193.8 / 198.9 / 309.7 | 17,863 |
| Queue wait | 14.0 / 110.9 / 887.6 / 4,173.6 | 28,571 | 28.7 / 79.4 / 198.6 / 587.7 | 17,863 |
| Decode | 0.1 / 0.1 / 0.2 / 27.3 | 28,571 | 0.0 / 0.1 / 0.1 / 50.8 | 17,863 |
| Normalize | 0.2 / 0.4 / 0.6 / 174.4 | 28,571 | 0.1 / 0.3 / 0.4 / 23.6 | 17,863 |
| Apply, all | 0.5 / 1.0 / 2.0 / 164.0 | 28,571 | 0.2 / 0.5 / 0.8 / 21.1 | 17,863 |
| Apply, simple | 0.5 / 0.9 / 1.8 / 164.0 | 26,782 | 0.2 / 0.5 / 0.7 / 21.1 | 16,743 |
| Apply, depth snapshot | 1.6 / 4.1 / 8.1 / 9.4 | 232 | 0.7 / 1.6 / 2.1 / 2.2 | 142 |
| Apply, depth delta | 0.4 / 0.9 / 1.3 / 48.0 | 1,557 | 0.2 / 0.4 / 0.7 / 1.7 | 978 |
| Downstream handoff | 0.1 / 0.2 / 0.4 / 265.5 | 28,571 | 0.1 / 0.1 / 0.2 / 0.6 | 17,863 |
| Reception to apply | 14.7 / 111.9 / 888.2 / 4,174.3 | 28,571 | 29.1 / 79.9 / 199.7 / 588.4 | 17,863 |
| Scheduled end to end | 125.7 / 250.1 / 1,178.0 / 8,609.7 | 28,571 | 148.5 / 208.7 / 311.5 / 728.6 | 17,863 |
| Concurrent quote read | 0.4 / 1.0 / 1.6 / 37.2 | 1,417 | 0.3 / 0.5 / 0.7 / 1.2 | 180 |

At 250,000 subscriptions, the 20-second run applied 1,999,960 of 2,000,000 offered frames, with 40 heartbeat controls and zero rejects, discards or downstream loss. Throughput was 99,996 observations/s, process CPU was 112.1% of one logical CPU and peak working set was 204.7 MiB. The queue peaked at 1,364 of 8,192 frames.

| Stage | P50 / P95 / P99 / sample max (µs) | Samples |
| --- | ---: | ---: |
| Scheduling delay | 106.9 / 190.3 / 201.4 / 6,100.3 | 86,964 |
| Queue wait | 16.3 / 54.6 / 364.0 / 14,652.4 | 86,964 |
| Decode | 0.1 / 0.1 / 0.2 / 55.1 | 86,964 |
| Normalize | 0.2 / 0.5 / 0.7 / 189.6 | 86,964 |
| Apply, all | 0.5 / 1.1 / 2.0 / 491.0 | 86,964 |
| Apply, simple | 0.5 / 1.0 / 1.7 / 491.0 | 81,553 |
| Apply, depth snapshot | 1.7 / 3.6 / 6.3 / 34.5 | 675 |
| Apply, depth delta | 0.4 / 1.0 / 1.4 / 30.0 | 4,736 |
| Downstream handoff | 0.1 / 0.3 / 0.5 / 12,527.1 | 86,964 |
| Reception to apply | 17.1 / 56.1 / 366.6 / 14,653.8 | 86,964 |
| Scheduled end to end | 127.2 / 207.8 / 571.3 / 14,683.2 | 86,964 |
| Concurrent quote read | 0.5 / 1.0 / 1.6 / 105.3 | 10,000 |

The reference workload kept up with 100,000 offered frames/s and met the 100 µs simple-application P99 objective. The 500,000 frames/s result establishes a quarter-second burst. The 1 ms reception P99 and 1 µs quote-read P99 varied across desktop runs. A repeat of the 20-second case during development reached 1.26 ms reception P99 and 7,621 queued frames with the same load shape. Queue wait and scheduling dominate the observed tails. A pilot should measure writer wake-up, dedicated CPU scheduling and quote contention on its actual host before committing to latency guarantees. Sharding across multiple independent writer lanes is warranted if representative feeds show sustained queue pressure or contention after those measurements.

### Explicit overload and replay

With a one-frame queue and 50,000 frames offered, one frame applied, one was discarded after admission and 49,998 were rejected. The queue high-water mark was one, process peak was 14.7 MiB, coalescing was zero and status was disconnected with continuity lost. Tests also saturated a downstream-only sink and verified that its loss was visible while valid current state continued to advance.

The identical 40,000-frame capture replayed twice with 30,252 applied observations and digest `2f6d6fa1282fa10b`. Each run saw 41 controls, 126 duplicates, 68 detected gaps, 20 reconnects, 81 snapshot recoveries and 9,707 rejected frames including the duplicates and dropped continuity. The last measured gap-to-snapshot application was 8 µs and 11 µs respectively on unpaced replay. Those values characterize local replay processing, with feed snapshot round-trip and end-to-end reconnect timing still to be measured against an authorized source. The fault fixture supplies depth snapshots to the hot equity and rebinds on reconnect. Other subscriptions stay invalidated by the stream gap until restored or given a suitable snapshot.

### Catalog construction and replacement

The separate release test constructs and swaps the actual Phase 1G in-memory projection while a writer applies normalized last-price updates across the hot 1% of subscriptions. It resolves one real scoped synthetic token and otherwise uses prebound market slots to separate the construction and processing costs. It changes that token at replacement, verifies stale state on the old lane and proves the old catalog is reclaimed when the test's explicit reader pin drops. The benchmark repeats at all three universe sizes. Provider resolution samples 25,000 bindings of the same hot token. The working-set monitor polls the child process roughly every 8 ms and distinguishes catalog residency, market state, replacement construction and an explicitly pinned previous generation.

| Instruments | Catalog estimate | Market-state estimate | Catalog-only working set | With market state | Previous catalog pinned | Previous catalog released | Process peak |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 10.3 MiB | 10.7 MiB | 17.4 MiB | 26.9 MiB | 38.6 MiB | 27.2 MiB | 40.8 MiB |
| 100,000 | 107.4 MiB | 85.5 MiB | 122.6 MiB | 206.9 MiB | 314.0 MiB | 204.5 MiB | 331.4 MiB |
| 250,000 | 262.8 MiB | 179.9 MiB | 301.2 MiB | 487.1 MiB | 774.1 MiB | 496.1 MiB | 863.0 MiB |

The residency columns use the median of the first eight samples at each paused boundary. At 250,000 instruments, initial construction reached 367.0 MiB in the sampled working set. Replacement construction and concurrent application reached 863.0 MiB at the process peak, 88.9 MiB above the observed pinned post-swap working set. That delta approximates temporary process residency. It includes builder scratch space, allocator behavior and other active memory. An old-generation pin retained an estimated 262.8 MiB of catalog data. Both catalog estimates together amount to 525.7 MiB before market state and overhead. The quote engine retains only copied bindings. Other catalog readers can still pin old generations, so host limits on long-lived reads and concurrent refreshes matter.

| Instruments | Initial build | Replacement build through install | Atomic swap | Updates during build | Direct apply P50 / P95 / P99 / max (µs) | Samples | Scoped binding P50 / P95 / P99 / max (µs) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10,000 | 83.3 ms | 91.6 ms | 1.3 µs | 468,528 | 0.2 / 0.3 / 0.4 / 94.3 | 1,831 | 0.9 / 1.4 / 1.8 / 67.6 |
| 100,000 | 1,134.1 ms | 1,278.6 ms | 0.8 µs | 5,221,245 | 0.2 / 0.4 / 0.8 / 57.0 | 20,396 | 0.9 / 1.3 / 2.2 / 82.0 |
| 250,000 | 2,918.8 ms | 3,965.0 ms | 0.9 µs | 11,667,909 | 0.3 / 0.6 / 1.0 / 226.7 | 45,578 | 1.3 / 2.0 / 2.4 / 307.6 |

CPU for the three replacement processes was 36.2%, 115.2% and 137.8% of one logical CPU respectively, including the measurement pauses. The 250,000-instrument result extends the Phase 1G memory audit to a process carrying live state. Phase 1G's prior 683 MiB peak came from its catalog workload. The reused 2.4 µs P99 provider binding here describes one hot token and cannot substitute for Phase 1G's 8.1 µs distributed provider-key lookup. Reassess the catalog footprint or provider index if measured pilot memory and subscription startup budgets warrant it. There is no real-feed refresh or mixed-provider history in this test. [Phase 1G workload](PHASE_1G.md#performance)

## Verification

- `cargo fmt --all -- --check`, Clippy with warnings denied, and locked offline debug and release builds passed.
- `cargo test --locked --offline` passed the regular test suite. Ten market-data tests and one additional catalog binding test cover exact conversion, multi-asset normalization, unknown or ambiguous mappings, expiry and generation changes, source isolation, concurrent reads, session rollover, quote freshness, duplicate and late data, bounded payloads, exact depth and recovery. A seeded 511-draw book comparison checks ordered state against a price-level map.
- `./scripts/test-db.ps1 -Offline` on PostgreSQL 18.6 passed 167 labeled checks in isolated databases and cleaned up the test cluster. The new check exercises the scoped market-data binding before and after a supervised replacement while the old processing lane fails closed. Existing checks on temporal token assignments, permission boundaries, scheduled effective changes, replay, atomic publication and recovery remain present.
- All 14 repository migrations through `0014_runtime_capability_projection.sql` and all 50 files under `local-data` matched their pre-work SHA-256 hashes. The Phase 2A brief cited 13 migrations. The starting repository contained 14. This phase adds no migration or dependency.
- The older opt-in Instrument Master performance profiles and backup workloads were outside this release measurement. Phase 2A exercised synthetic transport and replay. Native integration, exchange recovery round-trips, permission enforcement by a real provider, larger depth populations and long native soaks remain unmeasured.

## Phase 2B entry conditions

1. Confirm provider, dataset and consumer permissions for transport access, display, non-display use, storage, retention, replay and redistribution as applicable. Obtain credentials through the authorized process. Bind grants to the registered operation and use; keep credentials and private samples outside the repository.
2. Select one provider and market-data capability for a limited pilot. Obtain approved protocol documentation and representative packets for subscription acknowledgment, market status, sequence and reset semantics, depth, reconnect and replay or recovery. Verify source clocks, trading dates, quantity units, rate limits and unsubscribe behavior. Enforce hard bounds on incoming frames and on compressed and decompressed byte counts if the protocol compresses data.
3. Supervise a small authorized reference publication. Verify provider token, namespace, venue, segment and series crosswalks, precision and lifecycle for each subscribed listing, including reused tokens and expiring contracts. Define refresh polling, stale-read fallback, epoch handoff and rollback of an incorrect mapping before using the feed.
4. Reproduce loss, resets, stale mappings and permission expiry in a supervised pilot. Set an operational budget for sustained ingest, bursts, queue wait and recovery, concurrent reads and catalog memory. Run a representative soak and a refresh or reconnect during peak load. Compare stage and complete elapsed timings.

Native data publication still requires approved rights and verified identity crosswalks. BSE and NCDEX remain gated on representative authorized files. NSE currency, commodity and rates contract masters remain unverified. MCX member-master dependencies and verified spread semantics remain open. Government-debt completeness and warrant/IDR publication also remain open. The 504-second derivative full-snapshot reconciliation and the previously measured provider-resolution tail above its Phase 1G target remain existing costs. Phase 2A work ends at synthetic and replay verification. [Phase 1G risk register](PHASE_1G.md#operating-limits-and-phase-2-readiness) · [Source permissions](DATA_SOURCES.md)
