# Phase 3 history lifecycle and performance

## Checkpoint and scope

The reviewed core implementation is local commit `204687801ccd0f929c95eeb91ca6e2e90665d701`. The lifecycle package extends that implementation inside the separate synthetic loopback history database on PostgreSQL 18.7 and TimescaleDB 2.32.1. It preserves migration 0001, migration 0002 and the original financial catalog. No external endpoint, provider connection or automatic retention schedule was introduced.

| Milestone | Evidence and remaining scope |
| --- | --- |
| A | Added synthetic trade amendment lineage, distinct correcting identity, exact original preservation and a restart-safe prior-amendment fence. Verified reference input through normalization and a calendar with an overnight window, break and weekend closure. Reference and engine-accepted market status have persisted replay fixtures alongside daily, weekly, monthly and hourly editions. Connection controls, provider corrections and licensed source terms remain open. |
| B | Tested stable UUID versus a small equivalent bigint projection and checked reconstruction through its UUID map. The canonical domain stays on UUIDs. No persisted surrogate adoption, chunk-width change or multivenue sizing decision was made. |
| C | Added explicit, opt-in one-chunk conversion and reversal commands. Measured paired rowstore and columnstore sizes, conversion duration and WAL. A blocked conversion canceled cleanly, and aged raw amendments and candle corrections passed. True peak scratch, multi-layout Linux comparison and concurrent conversion admission under representative load remain open. |
| D | Added source/series/class-scoped raw expiry with a deletion budget, holds, correction/replay horizons, an idempotent receipt and cursor generation invalidation. Failed or uncertain overlap pauses maintenance through the shared lock. Local expiry only removes raw facts from the indexed retrieval projection. Restricted payload removal from lineage receipts, archives and backups requires an approved lifecycle and stays open. |
| E | Measured limited integrated-fixture SQL probes for price and range, exact volumes, activity ranks, open interest, rolling statistics, price moves, breadth and time buckets. Broad cross-asset and chain coverage, independent exact oracles for every probe and analytical interference at scale stay open. |
| F and G | Buffered batch-size and bounded chart measurements follow. The existing paced backlog findings and both original latency targets retain their distinction. Generic-plan stress, larger chart page ranges and sustained mixed writes remain open. |
| H through J | Added a private, manually dispatched Linux smoke workflow and a standalone runner for the actual integrated crate. The machine has no working WSL or Docker. GitHub repository access was verified. The token cannot retrieve billing usage, so available included Actions minutes could not be confirmed and no hosted job was dispatched. Large-scale and simultaneous gateway/analytics/history qualification stay open. |
| K | Local logical aged restore and existing replay and fault checks have their own evidence. Physical disk, host loss, RPO/RTO, backup scope and off-host restore remain deployment gates. |

## Correction, expiry and conversion contracts

An amendment has its own observation identity, a target trade, an optional expected prior amendment, and an evidenced exact replacement or cancellation. This is a synthetic trade contract. The target must survive in the same stream within the admitted backfill window. Its original bytes, source identity and existing receipts remain immutable. Amendments are visible as a distinct raw class. Raw trade pages still return original observed trades. There is no automatic candle recomputation from trade amendments. Rebuilding the impacted candles needs an authorized source correction policy and sufficient original evidence.

The resumed calendar oracle also passed a market-status event through the engine and persisted it as a locally identified control with absent exchange clock, provider clock and sequence. Reference observations kept their source sequence. The specification transition rejected a same-stream rewrite and created a distinct series with the new multiplier and catalog generation. The original series still returned its exact evidence. A different dataset without a grant was denied. Provider-aware changes, connection control and venue-session modeling on additional licensed sources remain open.

Retention is explicit and opt-in. The caller supplies the tested scope, cutoff, row budget, oldest correctable boundary and replay boundary. Applicable current source permission must succeed. A hold, active epoch, older or equal cutoff, or retained amendment lineage prevents expiry. The deletion, exact survivor cutoff, durable receipt and cursor invalidation commit together. Replaying the same receipt returns its original result, and writes cannot republish expired facts. Derived candles, original encoded audit receipts and conflict evidence remain subject to separate lifecycle requirements. SQL deletion reclaims logical rows. Allocation returned to the operating system after compaction or physical chunk drop remains unverified.

Maintenance takes a nonwaiting transaction-scoped exclusive advisory lock. The application reader, discovery and writer take the shared form. Failed ordinary maintenance transactions roll back explicitly. Reads and writes outside the application boundary, including direct SQL and old database administration scripts, need independent supervision. This guard is global to the history database and can pause otherwise disjoint operations. Keep it until representative plans and dependency ordering justify range-scoped admission. The original deadlock and the 600-read disjoint follow-up remain separate evidence. [Maintenance design](PHASE_3_IMPLEMENTATION_SPEC.md#maintenance-and-query-admission)

Columnstore is configured explicitly per hypertable. Both tables segment by stream. Observations order by effective time and the nanosecond remainder. Candles order by interval start and edition. Conversion checks the complete chunk bounds, an operator-supplied closed-age cutoff and absence of potentially overlapping active epochs. Conversion uses a 250 ms lock budget, 15-second statement budget, 16 MiB work memory and 256 MiB temporary-file limit. These are synthetic test controls. Community Edition feature availability and the package version are verified before use. Deployment and distribution rights remain separate. [Edition matrix](https://www.tigerdata.com/docs/get-started/choose-your-path/timescaledb-editions) · [Columnstore conversion](https://www.tigerdata.com/docs/reference/timescaledb/hypercore/convert_to_columnstore)

## Local measurements

The quiet Windows loopback run `6f29b43fd9d5426b825e73e963812056` converted the actual integrated fact and candle hypertables. The immutable observation identity, exact JSON bodies, receipts, checkpoints and new amendment metadata remained outside those hypertables. The table reports allocated bytes including index and TOAST allocation. It excludes WAL from the size ratio, temporary files, physical disk high-water and backup copies.

| Integrated relation | Rowstore bytes | Aged bytes | Ratio | Conversion time | WAL advance |
| --- | ---: | ---: | ---: | ---: | ---: |
| Observation, two chunks | 3,031,040 | 262,144 | 11.56× | 262 ms | 138,104 bytes |
| Candle, one chunk | 3,670,016 | 196,608 | 18.67× | 113 ms | 122,072 bytes |

The observation index allocation fell from 2,113,536 to 65,536 bytes. Candle indexes fell from 483,328 to 32,768 bytes. TOAST within the measured relations increased as encoded columns moved there. Earlier core evidence measured 5.71 MB of unchanged-design identity allocation and 5.96 MB of receipt allocation before this work. The new measurements do not imply an 11.56× reduction in whole history storage. A 4,026-row isolated series-key projection used 491,520 allocated heap and index bytes with UUID keys, versus 417,792 with bigint keys plus 40,960 for the canonical mapping. The small projection preserved all rows through the join. Temporary projection size excludes durable WAL and recovery overhead. This does not justify adding a production mapping.

The resumed fault run canceled a blocked conversion before commit, confirmed the chunk stayed in rowstore, and then converted it and rechecked its exact contents. Its sampled database file lengths peaked at 29,759,167 observation-side bytes and 27,211,455 candle-side bytes, with three samples and one sample respectively. Sampled WAL allocation was 50,331,648 bytes and observed temporary files were zero. These sparse samples are lower bounds. They do not establish peak conversion headroom. An uninstrumented quiet run supplies the timings in the paired table.

The expiry oracle removed 92 quote images, preserved all 158 exact survivors and preserved 60 checked candle editions. A protected open-interest retention attempt failed. An oversized expiry attempt failed and left the cut unchanged. A held shared maintenance lock caused immediate refusal. The successfully applied receipt replayed idempotently and old cursors were invalidated. Current reads expose the new retained frontier.

The resumed fault test terminated the expiry backend while it waited to insert the receipt. Its first transaction left no receipt. The next attempt expired the original 92 rows and reconciled all survivors. An exact receipt replay still succeeded after expiry. A new identity for the same expired quote was rejected and left no checkpoint or new fact. The application refused both overlapping and disjoint readers and a writer while the exclusive fence was held. A canceled reader recovered on the same service after the blocking database lock was released. The initial failed diagnostic used the old catalog generation in the synthetic quote. The repaired fixture reaches the retention rule and records the expected rejection.

The local custom-format dump was 1,768,829 bytes. Dump time was 0.95 s, restore including Timescale helpers 2.97 s, and exact comparison plus the restored reader's grant check 1.72 s. The sorted fingerprints covered 13 relations, including facts, identities, editions, amendment lineage, gap and repair records, holds, expiry receipts, producer manifests and checkpoints. The independent authority still denied raw access after restoration and allowed the derived page. The earlier harness run found no fingerprint differences after ordering its results. It had compared a parallel SQL union in arrival order and recorded a false failure. That attempt and both fingerprint sets remain preserved.

The larger final fixture produced a 3,714,550-byte dump and restored all 13 exact fingerprints. Dump, restore and verification took 1.14 s, 4.19 s and 2.41 s. The aged five-second candle correction hid its interval from current results while retaining both the older edition and the new tombstone.

### Integrated write and chart profiles

The 3,000-observation buffered mixed fixture drained 3,031 frames across 89 segments in 6.97 s. It reconciled exactly 749 trades and 70 editions and peaked at 2.63 MiB pending. The lifecycle test process peaked at 24.6 MiB working set across the suite, excluding PostgreSQL. The matched normalized callback and capture handoff p99s were 3.1 µs without history and 8.6 µs with history.

Four matched 2,400-observation trials replayed the same logical workload into independently scoped series. The 31-frame maximum required 85 transactions per trial and drained in 4.74–5.06 s. The 512-frame maximum under the existing 192 KiB byte budget reached 194 frames per transaction. It required 18 transactions and drained in 1.55–1.56 s. Median synchronous COMMIT was 39.5–47.1 ms with small batches and 43.3–48.1 ms with larger batches. Fewer commits produced the throughput difference. The defaults already support the larger bounded configuration. This experiment keeps serial writer ordering, fsync and the original durable receipt boundary and does not establish a sustained ingest rate.

The final six-run comparison added the original 100-frame cell. Drain time was 3.19–3.37 s at 31 max, 1.20–1.32 s at 100 max, and 0.95–1.07 s at 512 max. The corresponding transaction counts were 85, 27 and 18. The largest byte-limited batch still reached 194 frames. All runs reconciled 2,400 raw facts and 599 trades with exact values.

The resumed 2,000-frame/s trade scale diagnostic stopped at the seventh epoch with `QueueOverflow`. Six complete epochs reconciled 599,400 observations. In the failed epoch, the live engine accepted 99,900 trades, of which 39,050 were queued and reconciled durably. Total reconciled observations reached 638,450 across 700,000 offered frames. The explicit gap accounts for the missing history from that epoch. Ready segments peaked at 13 of 96 and 2.29 MB, so segment quota did not truncate it. One measured journal append, including file creation and writes, took 7.13 s. The maximum database COMMIT span in the same failed epoch was 163 ms and the oldest reported pending segment was 7.45 s. The 8,192-slot capture queue could absorb roughly 4.1 seconds at the offered rate. The instrumentation identifies the stage that stalled. It does not isolate filesystem, host scheduling, and storage-driver costs within that stage. Other local work overlapped this diagnostic.

The independent 1,500-frame/s diagnostic reconciled 98,868 observations in its first epoch. The second produced another `QueueOverflow`. It accepted 98,868 trades in the live engine and reconciled 39,037 in history. Across the two epochs it reconciled 137,905 observations out of 198,000 offered frames. In the failed epoch, sampled maximum journal sync was 2.48 s, database COMMIT 2.50 s and oldest pending segment age 10.03 s. Both runs retained exact counts across facts, identities, receipts and checkpoints through their declared durable prefixes. Neither run establishes a sustained ingestion envelope or a completed 1M qualification. Both stopped their disposable database clusters.

The 1,000-candle warm chart returned all 40 measured requests after five warmups in each run. Database execution p50/p95/p99 was **7.49/9.62/10.88 ms** in the first quiet run. Complete Rust p50/p95/p99 was **15.39/17.96/20.59 ms**. The second quiet run measured p99 of **10.19 ms** server and **18.87 ms** Rust. The co-location lifecycle run measured **7.81 ms** server and **15.33 ms** Rust p99 for the same chart shape, with only partial overlap from the independent gateway. The server measurements exclude planning, network and decoding. The Rust timer includes the active connection, retained frontier, permission checks, database results, decoding and page construction. It excludes client transport and scheduling delay. Results vary between short runs. Neither overall tail is qualified under the original required mixed load, and 40 samples cannot substantiate p99.9.

A prepared chart probe with a narrow range on the aged fixture executed one compressed chunk in both forced custom and generic modes. The generic plan retained a chunk-append layer. Each mode was exercised once. This does not establish a generic-plan lock ceiling or a fix for the earlier 1,015-chunk plan and lock-table exhaustion.

In the resumed 200-page run `f36e77ea57cd407fbbd718c062868d16`, p99 was **7.92 ms** server and **14.50 ms** Rust. Server and Rust maxima were 8.09 ms and 22.79 ms. Both targets passed in this isolated chart sample, including transient scheduling effects in the measured Rust interval. The 20-pair hot/aged comparison in `d910ee34753340ef9c526675b7b73d35` returned the same exact 250 trades and 60 editions. Median Rust trade-page latency was 10.99 ms rowstore and 12.35 ms columnstore. Median edition-page latency was 2.36 and 3.64 ms. The maximums were 13.14/14.91 ms for trade pages and 3.27/4.70 ms for edition pages. These are warm bounded fixture probes.

The final 200-page run `f72f769200f54d1faaec1567107614d4` measured **8.09 ms** server and **16.46 ms** Rust p99, with maxima of 8.41 and 31.71 ms. The same 1,000 candle editions were recovered exactly via both 100- and 500-row pages.

### Analytical probes

These are bounded synthetic SQL probes on the integrated schema. Trade totals were independently reconciled to 749 trades, 1,498 units and a signed price of −100. The returns query produces exact price differences and the prior close. It does not divide by zero or compute a floating-point return. Candle probes select the current edition before suppressing tombstones. Candle breadth here groups by represented interval, with too little diversity to represent a real market.

| Probe | Executions | Server median | Maximum | Shared blocks hit in final plan |
| --- | ---: | ---: | ---: | ---: |
| Raw extrema, price range and volume | 20 | 0.68 ms | 1.03 ms | 65 |
| Raw activity and volume ranking | 20 | 0.55 ms | 0.92 ms | 63 |
| Open-interest extrema | 20 | 3.13 ms | 6.34 ms | 674 |
| One-second raw time buckets | 20 | 0.68 ms | 1.17 ms | 63 |
| Candle moves and rolling exact components | 20 | 0.63 ms | 1.09 ms | 17 |
| Candle breadth | 20 | 0.49 ms | 1.12 ms | 17 |

Plans, buffer counters, actual rows and timing samples are saved in `analytical.json`. This small fixture does not measure separate per-query CPU, decoded byte counts, or representative derivative chains.

The resumed paired pressure probe reconciled two 6,000-observation streams, each with 1,499 trades and 2,998 units. The same exact total appeared in the final session candle computed by the analytics engine. Twenty warm probes per variant put server median volume aggregation at 1.38–1.44 ms from raw facts and 0.020–0.029 ms from the existing precomputed candle. The query shapes serve equivalent session totals in this fixture. They have different correction and freshness requirements.

Each paired trial scheduled 40 chart requests 20 ms apart while the writer drained. Both verified all 40 pages. Without analytical scans, chart medians were 2.99 ms scheduling, 2.80 ms after dispatch and 6.29 ms scheduled-to-response. With 40 exact analytical scans, medians were 2.75 ms, 2.96 ms and 5.92 ms. Scheduled-to-response maxima were 15.82 and 19.93 ms. Drain took 2.47 s and 2.38 s, respectively. This is one pair on a single Windows host. The sample shows successful overlap and supplies no stable interference budget. The scans and chart reader used independent connections.

### Gateway co-location

The actual TLS WebSocket gateway fixture and the history lifecycle ran as independent processes on the same Windows machine. Each gateway trial offered 50,000 mixed observations at 5,000/s with 100 clients, 1,024 instruments, 72% hot share and ten subscriptions per client. Both completed 100 of 100 clients, checked 39,000 required trades and recorded zero reliable overflow. The scheduled-to-verified p99 was 1.66 ms alone and 1.71 ms alongside history. P99.9 was 2.34 and 2.36 ms. Mailbox wait p99 was 2.06 and 2.24 ms, TLS flush p99 55.4 and 63.6 µs, and sampled scheduling delay p99 31.1 and 41.9 µs. Each result is one approximately ten-second sample at that scope. The trial measures co-location, with independent feeds and limited temporal overlap. It does not establish same-feed history overhead under catalog replacement, reconnection or slow clients. The previous stressed 5,000-client and limited 10,000-client findings remain binding.

## Reproduction and workload limits

Windows lifecycle and local logical restore:

```powershell
python scripts/test-history-slice.py --pg-bin target/phase-3r/pg187-lab/pgsql/bin --lifecycle
```

Add `--gateway-colocation` to reproduce the co-location trial with a fresh synthetic loopback certificate at the existing Phase 2E fixture paths. The harness runs the baseline before starting the paired process. [Gateway certificate setup](PHASE_2D.md#local-commands)

Authorized Linux Docker smoke with the pinned image:

```bash
bash scripts/test-history-lifecycle-linux.sh
```

Once included runner availability is confirmed and the reviewed workflow is present on the approved private branch, the exact dispatch and evidence commands are:

```powershell
gh workflow run phase-3-integrated-linux.yml --repo 0xSpoody/Parity --ref main
gh run list --repo 0xSpoody/Parity --workflow phase-3-integrated-linux.yml --limit 1
gh run watch RUN_ID --repo 0xSpoody/Parity --exit-status
gh run download RUN_ID --repo 0xSpoody/Parity --dir target/phase-3-lifecycle/hosted-linux
```

The Linux launcher limits the database container to two CPUs and 2 GiB RAM. It uses a loopback-only port and independent disposable source-authority and history databases. Its selected artifacts contain synthetic timings and plans. Local logical restore runs in the Windows supervisor. Dedicated-host Linux and a genuinely cold filesystem cache require separate infrastructure. A restarted process does not establish cold cache.

The mixed integration fixtures use thousands of rows per stream, a 512-frame transactional cap, short windows and a single admitted history reader per service instance. The separate local scale diagnostic grows one paced trade stream through successive sealed producer epochs, with an 8 GiB disk headroom floor and per-epoch reconciliation. It exercises the actual market/candle path, journal, COPY and checkpoints. It uses the existing synthetic-lab writer without per-batch entitlement calls. It supplies no representative mixed, chain or long-session proof. The earlier matched database trials retain their own data and commands. [Original matrix](PHASE_3R.md) · [Continuous workloads](PHASE_3_CONTINUOUS.md)

| Outstanding matrix group | Why unavailable here | Reproduction boundary |
| --- | --- | --- |
| Integrated 1M mixed observations | A separate 1M paced trade-only diagnostic does not cover the original mixed or expired-chain distribution. | Use the command below for the existing diagnostic. A representative mixed generator and exact full-payload oracle are still required. |
| Integrated 10M mixed observations | The current diagnostic accepts up to 1M. Even its 2K/s schedule would require at least 83 minutes of offered input for 10M, before verification. | Extend and verify the integrated driver and allocate an authorized Linux host and duration budget. |
| Integrated 50M mixed observations | A 2K/s offer alone would exceed six hours. Disk, restoration and aged mixed data budgets remain unverified. | Establish the 10M plan and measure resource headroom before scheduling 50M. |
| Integrated 100M mixed observations | A 2K/s offer alone would exceed 13 hours. No comparable host or qualified integrated generator is available. | Qualify 50M, exact restoration, and dedicated authorized capacity first. |
| Sustained 10K/s | Previous paced synthetic legacy workload saturated and sealed a gap. New lifecycle build was not rerun at this rate. | Use `scripts/test-history-slice.py --continuous` for the earlier paced rate sweep. A durable mixed 10K/s qualification needs a representative host and adequate journal throughput. |
| Sustained 50K/s | Earlier diagnostics failed the backlog bound before 50K/s. The lifecycle driver has no qualified mixed 50K/s configuration. | Reproduce the capped diagnostic in the continuous lab. Keep a receipt and gap oracle in the matched host workload. |
| Sustained 100K/s | The old database benchmark missed the original sustained target. Local integrated captures are bounded below a representative 100K/s sustained workload. | Use the matched Phase 3R lab as an isolated database reference and implement a separately budgeted integrated test. |
| Sustained 250K/s | Above the current synthesized CLI's offer ceiling. | Requires an extended injected workload, authorized representative hardware and the original database and journal receipt checks. |
| Controlled 500K/s burst | No integrated driver cell exists. The original benchmark did not drain the offered burst on time. | Requires the same fixture, durable backpressure definition and exact post-burst drain deadline on the target host. |
| 100-row atomic batches | Two matched local lifecycle samples passed. Their effective maximum was 100 frames. | Use the lifecycle harness for the matched test or `parity-history-slice drain SPOOL --batch-frames 100` for a separate isolated captured corpus. |
| 1K, 5K and 10K-row atomic batches | Each size exceeds the existing 512-frame cap. | Size memory, journal bytes, lock scope and worst-case rollback before extending the cap or measuring a larger atomic configuration. |
| 5K, 10K and practical 100K chart retrieval, and 10/50/100 concurrent readers | Per-page cap is 1,000, one reader is admitted per service, and the 1,100-candle series cannot exercise the larger progressive loads. | Retain the original matched lab large-page evidence. The integrated test must use stable multipage reads and an explicitly sized connection and contention test configuration. |
| Verified cold, aged mixed workload, outage backlog, market-session endurance and full gateway overlap | Windows co-location and local logical restore cover separate parts. There is no verified available dedicated Linux runner or cold-cache experiment here. | Run the Linux smoke on a verified allocation, then qualify a dedicated host with controlled impairment, separate admission, enough disk and an authorized restart and cold-cache method. |

```powershell
cargo build --locked --offline --release --bin parity-history-slice
python scripts/test-history-slice.py --pg-bin target/phase-3r/pg187-lab/pgsql/bin --scale-observations 1000000
```

The corresponding lower-rate diagnostic adds `--scale-rate 1500`.

## Original acceptance objectives

| Objective | Disposition |
| --- | --- |
| Sustainable 100,000 observations/s | Missed in the original matched database trial. The current paced trade diagnostic and short entitled mixed drain do not qualify this rate. |
| Controlled 500,000 observations/s burst | Missed in the original evaluation. This package did not rerun a representative integrated burst. |
| Warm database-side 1,000-candle p99 below 10 ms | Achieved in an isolated 200-page Windows run and missed in earlier quiet Windows runs. Representative integrated mixed-load verification remains open. |
| Complete local Rust retrieval and decoding p99 below 20 ms | Achieved on the same 200-page Windows sample, with a 22.79 ms maximum. The first lifecycle run missed the original target. Dedicated representative mixed-load qualification remains open. |
| Zero incorrect financial records | Scoped checks passed for the exact synthetic fixture values, session totals, original and amendment lineage, selected aged pages, survivors and restored-row fingerprints. Full original mixed scale and source semantics remain open. |
| Zero unexplained loss of durably acknowledged records | Scoped historical replay, interrupted maintenance, outage and logical restoration evidence passed. Physical disk, host, power and off-host failure domains remain open. |
| Bounded memory and backlog | Buffers, row limits and workload deadlines were enforced. Lab snapshots cover selected process resources. Larger steady-state workloads, memory during physical maintenance and production headroom remain open. |

## Verification and continuation

Formatting, warnings-denied all-target/all-feature Clippy, locked debug and release builds, 66 root tests, 15 standalone experiment tests, the two legacy isolated history cases, the full core and lifecycle oracles and Java/Protobuf interoperability passed. The 167 isolated catalog labels matched the previous run exactly. All 14 original catalog migrations, both previous history migration files, the 50 protected input artifacts and all seven retained Phase 3R archives were preserved. The 49 original requirement sections now contain 12 verified, 36 partial and one open. Section 19 moved to partial based on the analytical probes. Section 33 remains open for same-feed gateway and history verification under representative load. [Requirements traceability](REQUIREMENTS_TRACEABILITY.md)

The remaining work is representative integrated Linux qualification, licensed data and edition approval, larger and paced synthetic workload gates, raw amendments tied to affected candle rebuild, independently verified derivative-chain analytics, full authenticated archival and lawful deletion of every retained copy, interrupted physical maintenance and independent recovery proof with agreed RPO and RTO. The local working-tree changes remain above `2046878`. Read `target/phase-3-lifecycle/checkpoint.json` for exact evidence paths and preserved failure attempts. This report ends before consolidated final Phase 3 review.

For an eventual offline Parquet/DuckDB handoff, preserve exact integer coefficients and scale, nullable fields, immutable identities, complete editions, each clock and the trading date as independent fields. A decimal with only 38 declared digits cannot carry the full signed 128-bit range. A single 64-bit nanosecond timestamp also has a narrower date range than the history representation. Evaluate lossless carriers and round-trip them through the chosen writer and reader before enabling export. A licensed archive and restore needs operation-specific grants, an exact manifest and reconciliation before any source expiry. The lab verified PostgreSQL logical backup and restoration. Parquet export, DuckDB reads and lawful deletion across archive copies remain unverified. [Parquet logical types](https://parquet.apache.org/docs/file-format/types/logicaltypes/)
