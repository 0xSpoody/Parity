# Phase 3R historical market-data storage evaluation

The evaluation is isolated from the Parity data path and from its authoritative PostgreSQL service. Synthetic data is used throughout. Engine selection requires a matched run and owner approval. [Storage boundary](MARKET_DATA_STORAGE.md) [Evaluation policy](decisions/0004-evidence-based-technology-evaluation.md)

**Disposition.** The matched one-million-observation evaluation and targeted chart and retention checks are complete. All three candidates passed the exact financial, process recovery and archive restoration gates at that scope. On 2026-11-26 the owner approved TimescaleDB 2.32.1 on PostgreSQL 18.7 for the initial scoped history store. Its bounded chart path was the only tested configuration that met the 20 ms Rust p99 objective. All three missed the standard ingestion and burst objectives. A subsequent amendment authorizes the first isolated synthetic development slice. [Accepted ADR](decisions/0007-historical-storage-evaluation-gates.md) · [Limited development entry](PHASE_3_SLICE.md) · [Phase 3 prerequisites](#reproduction-and-open-gates)

The decision review separates standard hosted storage accounting from the isolated Windows observation-columnstore probe. It records the original 49-section traceability audit, the unverified server-side 10 ms p99 target and separate Phase 3 development and production gates. The benchmark baseline remains `255aefcf80c61e0b5963aba62af24a0e29cd7c2b`. [Final decision review](PHASE_3R_DECISION_REVIEW.md) · [Requirements traceability](REQUIREMENTS_TRACEABILITY.md) · [Proposed implementation specification](PHASE_3_IMPLEMENTATION_SPEC.md)

## GitHub Actions checkpoint

The matched Linux workflow is staged for a standard hosted Ubuntu 24.04 runner and a manual dispatch. Existing Windows measurements remain in [Native results](#native-results). The workflow runs all three engines sequentially under 1.5 CPUs and 3 GiB per container, using independent Docker volumes, loopback ports, pinned linux/amd64 images and one synthetic corpus. It preserves partial evidence and checksums. A hosted round is comparative development evidence. Dedicated production hardware, source permissions, Android and multi-hour gateway validation remain separate. [Execution and upload runbook](PHASE_3R_GH_RUNBOOK.md)

| Work | Disposition |
| --- | --- |
| Recover interrupted work | Verified the existing manual workflow, added Compose overlay, coordinator, per-engine runner, artifact collector, upload scanner and upload manifest. The earlier dedicated Linux launcher also had a stray argument before output redirection, which was removed. |
| Git review | GitHub reported private visibility and administrator access. Git confirmed the remote had no branches or tags. The 218 reviewed staged blobs were scanned and verified before pushing main at `281090a677c3d0934ebf608b58bfac584e647586`. The local capture reference and 50 original source artifacts stayed local. |
| Reproducibility | Rust 1.99.1, vendor Linux images verified by manifest, manual inputs bounded by mode, all raw outputs collected separately from database volumes. |
| Adapter verification | Local QuestDB HTTP line protocol and TimescaleDB reused-stage COPY matched the Windows oracle. ClickHouse RowBinary matched both Linux rounds. All three preserved signed coefficients, missing fields, distinct identities at identical financial values and complete revisions. |
| Matched engine run | GitHub indexed workflow 431483131. The [first smoke](https://github.com/0xSpoody/Parity/actions/runs/45803973049) verified TimescaleDB and QuestDB through restart, then failed the three-engine gate because ClickHouse timed out before the first query. The [second smoke](https://github.com/0xSpoody/Parity/actions/runs/45805098638) passed all three initial and recovered oracles. |

The hosted workflow uses Timescale COPY with a session-local staging table, QuestDB HTTP line protocol with predeclared exact decimal columns, and ClickHouse RowBinary with exact sign extension. The previous Windows trials used per-transaction staging, QuestDB PG-wire SQL and no ClickHouse server. These transport and batching changes are experimental and require a fresh matched host round. The Rust runner reports generation, serialization, dispatch-to-acknowledgement, scheduled latency, complete visibility and replay or restart separately. Windows continued to use its original comparison configuration. ClickHouse physical and logical counts before merges, Linux backup and restore, warm chart probes, concurrency and additional batch sizes are staged for hosted execution.

| Hosted/Linux selection gate | ClickHouse | TimescaleDB | QuestDB |
| --- | --- | --- | --- |
| Exact prices, quantities, timestamps and revision oracle | Passed standard | Passed standard | Passed standard |
| Durable restart and network receipt loss | Passed standard | Passed standard | Passed standard |
| Linux archive and restoration | Passed in recovery round | Passed in recovery round | Passed in recovery round |
| Sustained 100K/s and scheduled 500K/s burst | Both targets missed | Both targets missed | Both targets missed |
| Warm 1,000-candle Rust retrieval | Standard 201.85 ms p99, bounded 87.44 ms | Standard 54.57 ms p99, bounded 10.98 ms | Standard 28.52 ms p99, bounded 39.63 ms |

Release provenance was verified for checkout v7.0.1 and upload-artifact v7.0.2 using their official tags and signed commit metadata. The pinned setup uses read-only contents permissions, explicit resource caps, a private/main guard, a job timeout, bounded retention and ephemeral credentials. Actionlint 1.7.12, Git Bash syntax and the merged Docker Compose configuration passed local checks. A separate test verified artifact redaction, exclusion of database archives and mismatch detection.

The full local upload scan found 218 eligible paths with zero credential or unexpected-binary indicators. The ignored inventory contained all 50 original source files, generated databases and benchmark outputs, and test credential material. It included 9,874 small text files that were scanned without emitting matched values. Existing Git blobs and the final index received separate inspections. The 14 staged migrations matched the exact reference bytes. All 50 original source hashes matched locally. [Reviewed upload paths](INITIAL_UPLOAD_FILES.txt) [GitHub runbook](PHASE_3R_GH_RUNBOOK.md)

All 74 baseline Rust tests and four history tests passed locally. Formatting, Clippy with warnings denied, debug and release builds, 167 isolated PostgreSQL checks, catalog backup and restore, Java Protobuf round trip and representative Phase 2A, Phase 2C and Phase 2E workloads passed. The TimescaleDB and QuestDB bulk smoke fixtures each passed application receipt-loss replay with 2,248 observations and all 3,200 candle records. The later Linux comparison separately verified lost wire receipts for all three engines. All 64 preserved files matched the Phase 3R checkpoint, with 36 independently documented older hashes also matching. [Wire replay](#matched-crash-and-restore)

Local evidence is under the ignored `target/phase-3r-gh/` directory. It includes `checkpoint.json`, the full audit and exclusions, staged checksums, image digests, regression logs, adapter oracles and per-attempt Actions evidence. The failed first smoke archive's SHA-256 is `87f55870469af9ed0c0d7b2bb167d60e5da5467ff7f2a5e15fe7e5a794cba279`, which matches GitHub artifact 15108768410. A Linux result with mismatched or missing financial output remains ineligible for an engine recommendation.

The first runner exposed about 12.5 GiB free before setup. The lowest sampled free capacity was 7.7 GiB after all three images had been pulled. The revised runner reclaims only candidate images it introduced and retains its 4 GiB runtime abort floor. The ClickHouse patch removes a manual eight-thread merge pool that was incompatible with the release's mutation threshold. Candidate failures now capture ClickHouse's server error log. [MergeTree setting limits](https://github.com/ClickHouse/ClickHouse/blob/v26.8.47.5-lts/src/Storages/MergeTree/MergeTreeSettings.cpp)

### Benchmark evidence manifest

Each completed attempt keeps the exact ZIP, its GitHub metadata, job logs and extracted evidence in `target/phase-3r-gh/runs/RUN_ID-ATTEMPT/`. Each benchmark job runs its candidates sequentially. The cancelled dispatch ended before any candidate started. Timings from separate runners remain separate experiments. Artifact digests are SHA-256.

| Run | Mode and initial dataset | Executed commit | Artifact / SHA-256 |
| --- | --- | --- | --- |
| [45803973049](https://github.com/0xSpoody/Parity/actions/runs/45803973049) | First smoke, 100K / 14K | `281090a` | 15108768410 / `87f55870469af9ed0c0d7b2bb167d60e5da5467ff7f2a5e15fe7e5a794cba279` |
| [45805098638](https://github.com/0xSpoody/Parity/actions/runs/45805098638) | Verified smoke, 100K / 14K | `89c3fa3` | 15110405198 / `0b466c591e5dadfc5831cbc547f2f94dcb37b440a8ef661033ca26b6168d430c` |
| [45806090541](https://github.com/0xSpoody/Parity/actions/runs/45806090541) | Stale dispatch, cancelled before candidate trials | `89c3fa3` | 15110400723 / `2f1b9ef37d923fb910878c5e47871ac0f103c7d0c7f9b642f75c0227eefaeee5` |
| [45806239292](https://github.com/0xSpoody/Parity/actions/runs/45806239292) | Standard, 1M / 155K | `674fc9d` | 15111496302 / `1fc8d1d4790dcb5c33e1585bbaaf6b538581ce70d33dae3a32060b0a07af9c27` |
| [45810712165](https://github.com/0xSpoody/Parity/actions/runs/45810712165) | Extended, 1M / 155K | `4612fd4` | 15113429092 / `3febd3d9091095e49a45b3e39073fc7b592f596231617fe717e36b5b408e5fbe` |
| [45815147486](https://github.com/0xSpoody/Parity/actions/runs/45815147486) | Recovery, 1M / 155K | `8d89b65` | 15116990807 / `61b523e623021ae9e429529e4cc85f0ae1d38974d8640cb52b22d5993be37a10` |
| [45819724508](https://github.com/0xSpoody/Parity/actions/runs/45819724508) | Targeted query and retention, 10K / 155K | `9359303` | 15118416450 / `1bfb259ca0064c358941146f90c01d4dfe3b752fae8744ae4c3b4020661d4824` |

### Matched smoke measurements

The successful smoke loaded 100,000 observations and 14,000 base candles, with 2,000 additional revisions. All three matched the independent query and exact-row oracles, then matched again at 100,200 observations after retry and process restart. ClickHouse's pre-merge physical count was 100,356 while its ReplacingMergeTree `FINAL` query returned 100,000 logical rows. Versions, memory caps, restart evidence and the per-candidate logs are in artifact 15110405198, SHA-256 `0b466c591e5dadfc5831cbc547f2f94dcb37b440a8ef661033ca26b6168d430c`. [Successful smoke run](https://github.com/0xSpoody/Parity/actions/runs/45805098638)

| Candidate | Acknowledged observations/s, offered 10,000/s | Completed 100-candle reads | Read p50 / p95 / max after dispatch | Pre- to post-restart oracle |
| --- | ---: | ---: | ---: | ---: |
| ClickHouse | 9,987 | 40/40 | 25.84 / 41.24 / 60.95 ms | 15 s |
| TimescaleDB | 9,964 | 40/40 | 20.65 / 28.69 / 282.15 ms | 6 s |
| QuestDB | 9,974 | 40/40 | 12.13 / 29.16 / 41.77 ms | 13 s |

At 40 samples the calculated p99 is the maximum. This warm loopback smoke exercised runtime behavior and recovery on one VM. It had no archive/restore stage. The first standard dispatch was cancelled when GitHub assigned it the preceding main revision. Its archive remains separate from the replacement round. [Cancelled dispatch](https://github.com/0xSpoody/Parity/actions/runs/45806090541)

### First million-observation round

The standard workload ran all three engines on one Intel Xeon Platinum 8370C Ubuntu VM. Every engine matched 1,000,000 original observations and 177,144 candle rows, then matched 1,148,400 observations and the same candle editions after the burst, interrupted writer, deliberately lost server receipt and restart. Each interrupted client had acknowledged 1,900 records. All 1,900 were visible before replay. The receipt proxy intercepted HTTP 200, PostgreSQL COMMIT and HTTP 204 respectively, without delivering them to the client. [Standard run](https://github.com/0xSpoody/Parity/actions/runs/45806239292)

| Candidate | Acknowledged/s at 100K/s offer | Warm 1,000-candle reads, p99 after dispatch | Five-reader p99 after dispatch / scheduled | SIGKILL to exact oracle | Archive/restore outcome |
| --- | ---: | ---: | ---: | ---: | --- |
| ClickHouse | 25,238 | 201.85 ms, 200/200 | 736.82 ms / 93.58 s, 1,000/1,000 | 190 s | ZIP backup, 57,597,298 bytes in 12 s. The synchronous restore client timed out at 150 s before reporting a server result. |
| TimescaleDB | 23,786 | 54.57 ms, 200/200 | 329.36 ms / 40.34 s, 1,000/1,000 | 39 s | Logical backup, 70,812,833 bytes in 13 s. The target inherited the installed TimescaleDB extension and explicit creation aborted before import. |
| QuestDB | 28,764 | 28.52 ms, 200/200 | 208.90 ms / 3.39 s, 1,000/1,000 | 40 s | Checkpoint creation and release succeeded. The live archive process returned 1, so no restore was attempted. |

The 20,000-observation concurrent writer overlapped the start of the five-reader trial. Some readers continued draining scheduled queries after the writer completed. The TimescaleDB plan trees exceeded the artifact text cap. The collector preserved all twelve timing footers and each top-level row count. Preserve this artifact as a completed workload and restart comparison with three failed restore gates. Artifact 15111496302 has verified SHA-256 `1fc8d1d4790dcb5c33e1585bbaaf6b538581ce70d33dae3a32060b0a07af9c27`.

The follow-up uses ClickHouse native directory backup with asynchronous restore state and progress, a clean PostgreSQL template for logical restore, and a read-only sparse archive of the paused QuestDB checkpoint volume. The initial 12.03 GiB of free disk on the standard runner was below the default ten-million-row profile's 22 GiB preflight. The extended checks run at one million observations and 155,000 candles. [Extended workload](https://github.com/0xSpoody/Parity/actions/runs/45810712165)

### Extended workload and recovery isolation

The extended million-row round ran at `4612fd43941bf12489022c89e62d5c9b8e0c4485` on one AMD EPYC 7763 VM. The initial exact counts and digests matched across all three. No candidate completed archive and restore. Artifact 15113429092 has verified SHA-256 `3febd3d9091095e49a45b3e39073fc7b592f596231617fe717e36b5b408e5fbe`. [Extended run](https://github.com/0xSpoody/Parity/actions/runs/45810712165)

| Candidate | Actual failure boundary | Valid evidence retained |
| --- | --- | --- |
| ClickHouse | The 2 GiB internal memory limit rejected 1,643 of 2,000 ten-reader chart requests. The harness exited before recovery. | 357 completed reads had 1.19 s p99 after dispatch. The initial precision, full revision and query oracle matched. |
| TimescaleDB | The server reported shared-memory lock table exhaustion and identified `max_locks_per_transaction`. The interrupted writer then failed before the intended timeout. | At 50 readers, 129 of 1,500 requests completed, with 7.39 s p99 among completed requests. The 100-reader test also failed. |
| QuestDB | The 100-reader trial hit its connection deadline. The archive failed because the image had no `tar` executable. | Ten readers completed 2,000/2,000 at 449 ms p99 after dispatch and 20.06 s scheduled p99. At 50 readers, 1,500/1,500 completed at 1.45 s p99 after dispatch. The active-writer crash recovered all 300 acknowledged records before replay, and the full 1,632,400-observation restart oracle passed. |

The separate recovery workflow uses the same one-million-observation corpus and all exact oracles. It isolates restoration, active-writer failure, maintenance and retention from exploratory concurrency. QuestDB uses the hosted runner's GNU tar against its label-verified isolated Docker volume while its checkpointed process is paused. It restores into a new labeled volume and checks the checkpoint marker was consumed. The recovery job also compares a bounded calendar window and the original chart query for all three candidates, with independent equality of the returned page and server plan evidence.

### Matched crash and restore

The recovery job ran all three candidates sequentially on one AMD EPYC 9V45 runner at `8d89b6545e0b0be5384c49ef682a9db41ffb6035`. All three matched the initial, post-crash and restored digests. The restored copies held 1,007,400 observations and 177,144 complete candle records, including 22,144 additional editions. During active-writer server failure, each engine retained the exact 100 acknowledged records before replay. The independent query oracle covered fifteen candle series, two pages per series, aggregate trade quantity and all seven raw-history shapes. [Recovery run](https://github.com/0xSpoody/Parity/actions/runs/45815147486)

An independent comparison of the archived chunk digests matched across candidates and among restart, restore and post-maintenance stages. SHA-256 of the ordered binary chunk digests was `8b9db848e61d4720eb26a1301d4e3b490be84cc96e093b686772d40f971b2cf8` for observations and `64e3bb66b61f7f671282cca510b0a500efde0689183f5c1bf4ccfe1b72aba6fe` for candle history.

| Candidate | Backup | Restore through exact oracle | Maintenance and correction | Scoped retention |
| --- | --- | ---: | --- | --- |
| ClickHouse | Native directory, 81,087,456 bytes in 7 s | 126 s | January part merge and four exact editions after correction | Passed. Removed 24,979 rows and verified the remaining 152,166. |
| TimescaleDB | Logical dump, 63,151,438 bytes in 8 s | 63 s | Columnstore conversion and four exact editions after correction | Concurrent unbounded read and chunk-drop lock acquisition deadlocked. |
| QuestDB | Checkpoint sparse archive, 1,918,556,160 bytes in 11 s | 43 s | January Parquet partition and four exact editions after correction | Passed. Removed 24,979 rows and verified the remaining 152,166 with the same digests as ClickHouse. |

ClickHouse async restore reached `RESTORED` after reading 46,427 files. TimescaleDB restored into a database created from `template0` and passed both restore helpers. The logical dump's SHA-256 was `3f3ee3bde9b094d46acaf044e8478c5bfebc1b342cb0ccb5b72102080aacf336`. QuestDB's source archive contained 55 checkpoint entries and 31,260 database entries. It restored into a fresh volume and consumed the restore marker. The sparse archive's SHA-256 was `727729535672cebf9fca5be20eb74dc632f72aa9a8c054dde043c8e77551456c`. Archive files remained on the disposable runner. The evidence preserves sizes, status, hashes and exact restored-row receipts. Artifact 15116990807 has verified SHA-256 `61b523e623021ae9e429529e4cc85f0ae1d38974d8640cb52b22d5993be37a10`.

In the recovery trial, ClickHouse's merged January candle part held 24,978 rows in 754,922 bytes and reported 18,584,402 uncompressed bytes. The TimescaleDB old chunk went from 39,706,624 total bytes to 2,629,632 reported columnstore bytes. QuestDB's January Parquet partition occupied 1,277,961 reported bytes. The TimescaleDB chunk spans a different range and the engines count different metadata. These single-partition results establish maintained data correctness and record local storage effects.

With merges stopped, ClickHouse had 1,000,456 physical observations against 1,000,000 logical observations, and 177,149 physical candle rows against 177,144 exact editions. The fixture replayed three editions of candle 41,987, then verified full edition reads, both latest-revision pages in each series, the aggregate and all seven raw shapes. The logical read paths use `FINAL` before revision selection or aggregation. Direct physical counts include retries. Those stored duplicates add bytes, merge work and read-time reconciliation. They must never appear on the public historical query boundary.

The recovery workflow had a nonzero exit for each candidate because a shell argument error stopped the chart timing stage after the verified equal-page stage. TimescaleDB also hit a lock-order deadlock while dropping the oldest portion under the unbounded readers. The targeted follow-up retains the full 155,000-candle fixture, loads 10,000 observations, and compares original and bounded reads on one runner. It tests TimescaleDB retention with explicitly disjoint reader windows and preserves any retry after reader drain as separate evidence. It avoids rerunning the already verified million-row archives.

TimescaleDB's targeted retention passed with the disjoint windows. The columnstore conversion and size measurement took 1.626 s. A fourth edition became visible and verified in 17.0 ms after dispatch. The first chunk-drop statement succeeded in 452 ms while five reader sessions served 600/600 requests, with 53.69 ms p99 after dispatch. It removed 46,437 editions in the physical range ending 28 March 2005. The independent oracle verified all 130,708 surviving editions and an unchanged 1,000-candle reader hash. The retention period differs from ClickHouse and QuestDB because the TimescaleDB lab used 90-day chunks. The earlier unbounded-reader deadlock remains an observed failure and admission-control requirement. [Targeted comparison](https://github.com/0xSpoody/Parity/actions/runs/45819724508)

The extended round acknowledged the initial million observations at 21,047/s for ClickHouse, 19,149/s for TimescaleDB and 24,847/s for QuestDB. These are a second round on different hosted hardware. For later ingestion cells, each engine received 100,000 inputs per setting. All reported cells reached their expected visible counts. ClickHouse stopped before those cells.

| Batch size / offered observations per second | TimescaleDB acknowledged/s | QuestDB acknowledged/s |
| --- | ---: | ---: |
| 100 / 10,000 | 9,991 | 9,996 |
| 1,000 / 50,000 | 22,223 | 33,822 |
| 5,000 / 100,000 | 19,292 | 49,651 |
| 10,000 / 250,000 | 20,042 | 62,014 |

The two largest batch cells had only 20 and 10 batches. QuestDB's 62,014/s is a short 100,000-record trial and does not establish a sustainable session rate. At the equivalent 10,000-row batch, after-dispatch maxima were 573 ms for TimescaleDB and 67 ms for QuestDB.

### Chart query planning and pruning

A new bounded query requests the same series, revision semantics, order and 1,000-row limit. Its half-open UTC bounds cover full requested days, from 9 February through 1 March 2005 for this fixture. Both original and bounded results must equal the independent latest-revision page. The times and plan controls are separate from the standard baseline.

An isolated Windows functional check returned the same 1,000-row hash for TimescaleDB and QuestDB. In one TimescaleDB Windows plan sample per setting, the unbounded query used 1,015 chunk index scans and took 2,802 ms to plan. The bounded literal used one chunk and took 8.45 ms to plan. A forced custom plan used one chunk and took 7.99 ms. A newly created forced generic plan used one visible chunk but took 2,902 ms to plan. Those single invocations exercise the commands and illustrate plan generation with differing cache state. They leave Windows tail latency and repeated parameterized generic-plan reuse unmeasured. [PostgreSQL prepared plans](https://www.postgresql.org/docs/18/sql-prepare.html) [Lock-table sizing](https://www.postgresql.org/docs/18/runtime-config-locks.html)

The matched Linux query round ran on an AMD EPYC 7763 VM with two vCPUs, 8.32 GB RAM and an ext4 root, under the same 1.5 CPU and 3 GiB container caps. Original and bounded queries matched the same independent page hash `06f21d6c60258c5a45fbd3795b626331616f9f5f6c418f4ce8d31191e01ae6f8`. Each cell completed 200/200 requests and returned 200,000 rows. The query round had no concurrent ingestion and retained the standard candle corpus. It is a targeted read comparison separate from the standard million-observation workload. [Query evidence](https://github.com/0xSpoody/Parity/actions/runs/45819724508)

| Candidate | Original Rust p50 / p95 / p99 / max | Bounded Rust p50 / p95 / p99 / max | Original / bounded dispatch delay p99 | Original / bounded scheduled p99 |
| --- | ---: | ---: | ---: | ---: |
| ClickHouse | 96.86 / 192.77 / 230.03 / 278.56 ms | 39.22 / 60.29 / 87.44 / 108.62 ms | 12,453.09 / 339.00 ms | 12,549.59 / 388.81 ms |
| TimescaleDB | 63.06 / 70.91 / 78.76 / 892.74 ms | 8.56 / 10.37 / 10.98 / 25.59 ms | 3,559.99 / 1.95 ms | 3,632.78 / 13.13 ms |
| QuestDB | 30.16 / 59.36 / 81.19 / 99.84 ms | 19.15 / 25.53 / 39.63 / 49.28 ms | 50.41 / 1.70 ms | 100.30 / 41.33 ms |

Rust latency starts at dispatch and includes SQL construction, request, database work, response and exact row decoding. Dispatch delay is the wait from the intended schedule. Scheduled completion measures their combined delay on each sample. Tail percentiles cannot be subtracted from each other to recover these components.

| Candidate or TimescaleDB plan | Server execution min / median / max | Planning min / median / max | Observed work |
| --- | ---: | ---: | --- |
| ClickHouse original → bounded | 80 / 84 / 137 → 26 / 27 / 43 ms | Integrated query log timing | Rows read fell from 30,576 to 16,384 |
| TimescaleDB original | 58.96 / 60.23 / 71.58 ms | 691.52 / 755.38 / 784.97 ms | 1,015 chunk indexes, 2,497 shared-buffer hits |
| TimescaleDB bounded literal | 4.28 / 4.53 / 4.77 ms | 5.60 / 5.97 / 6.84 ms | One chunk index, 408 shared-buffer hits |
| TimescaleDB forced custom bounded | 4.15 / 4.34 / 4.59 ms | 6.04 / 6.24 / 6.88 ms | One chunk index, 408 shared-buffer hits |
| TimescaleDB forced generic bounded, fresh prepare | 11.90 / 12.55 / 13.56 ms | 698.54 / 712.52 / 782.87 ms | One visible chunk index, 408 shared-buffer hits |
| QuestDB original → bounded | 13.74 / 20.84 / 55.39 → 8.77 / 9.64 / 39.30 ms | Median HTTP compiler time below the reported millisecond precision for both | 1,000 exact rows per probe |

There are 12 probes per server variant. ClickHouse query-log duration, PostgreSQL execution time and QuestDB HTTP execution have different instrumentation scopes. TimescaleDB's bounded server samples all finished below 10 ms. Establishing the server p99 requires more samples. Its original and bounded plans used the corresponding per-chunk series index. The large time-range improvement came from pruning chunks, with the same output and logical index design. The image reported `max_locks_per_transaction=128` and `plan_cache_mode=auto` in the targeted run. A fresh forced generic plan still incurred broad planning work with one visible execution chunk. Cached generic reuse and deployed connection plans remain unverified. Preserve stable query windows, track plan use, and verify the actual pooled execution behavior before forcing a plan mode. The archived compact counters, raw plan samples and hashes retain the evidence. Some large raw plan bodies exceed the artifact text bound.

### Million-row latency and resource measurements

| Candidate | Load batch ACK p50 / p95 / p99 / p99.9 / max | Load scheduled to ACK p99 | Late writes over 5 ms | Rust row generation / serialization p50, 1,000 rows |
| --- | ---: | ---: | ---: | ---: |
| ClickHouse | 18.47 / 41.92 / 55.27 / 71.52 / 73.44 ms | 29.07 s | 999/1,000 | 12.13 / 0.20 ms |
| TimescaleDB | 30.62 / 44.20 / 64.52 / 771.82 / 940.32 ms | 31.77 s | 999/1,000 | 5.24 / 0.36 ms |
| QuestDB | 14.91 / 36.63 / 53.79 / 684.75 / 874.83 ms | 24.33 s | 1,000/1,000 | 13.37 / 2.81 ms |

Batch ACK after dispatch includes serialization, transport and database work. Scheduled latency also includes waiting for the paced, serial sender. Row generation occurs before dispatch. At 1,000 samples the p99.9 depends on very few observations. The burst offered 125,000 observations in 250 ms. ClickHouse took 5.84 s to acknowledge all inputs, TimescaleDB took 4.48 s and QuestDB took 3.32 s. The reconciled count passed. All three missed the measured 100,000/s historical target and the 500,000/s burst deadline under this load and client path.

| Candidate | 1,000-candle repeat after dispatch p50 / p95 / p99 / max | 100,000-candle reads delivered / max after dispatch | 100-row trades / quotes / depth p50 | CPU sample median / max | Sampled peak engine memory |
| --- | ---: | ---: | ---: | ---: | ---: |
| ClickHouse | 77.55 / 154.18 / 201.85 / 211.43 ms | 5/5 / 2.17 s | 26.15 / 21.32 / 24.56 ms | 120.7% / 153.5%, n=118 | 1,328 MiB |
| TimescaleDB | 48.10 / 52.06 / 54.57 / 584.34 ms | 5/5 / 1.18 s | 1.75 / 1.44 / 1.66 ms | 96.3% / 152.4%, n=41 | 752 MiB |
| QuestDB | 20.10 / 24.29 / 28.52 / 33.19 ms | 5/5 / 0.83 s | 5.48 / 5.19 / 5.07 ms | 122.7% / 153.5%, n=29 | 1,835 MiB |

All three missed the 20 ms Rust chart p99 target in this round. ClickHouse's 12 server-side samples ranged from 66 to 176 ms. QuestDB's 12 HTTP execution timings ranged from 15.7 to 43.5 ms. The 12 TimescaleDB execution footers ranged from 46.7 to 51.0 ms, with another 499.2 to 598.1 ms in the separate unprepared planning probes. The large unbounded interval and many candidate chunks explain why planning matters. Prepared Rust reads amortize that cost. The probes use different instrumentation scopes and are too few to establish a server p99. The follow-up records compact planning, execution and buffer counters. No cold filesystem-cache conclusion follows from these warm probes or process restarts. The 100, 500, 1,000, 5,000, 10,000 and 100,000-candle requests, separate raw history shapes and all scheduling histograms are in the artifact.

| Candidate | Observation data bytes / logical row | Candle data bytes / stored edition | Allocated database root after restart |
| --- | ---: | ---: | ---: |
| ClickHouse | 45,805,243 / 39.89 | 15,991,410 / 90.27 | 680.2 MiB |
| TimescaleDB | 1,066,500,096 / 928.68 | 226,746,368 / 1,280.01 | 2,286 MiB |
| QuestDB | 1,062,498,304 / 925.20 | 388,112,384 / 2,190.94 | 1,838 MiB |

These use active compressed parts for ClickHouse, allocated hypertable and index bytes for TimescaleDB, and engine-reported partition sizes for QuestDB. ClickHouse still had 100 extra physical observation rows and two extra physical candle rows. Its observation codec bytes were 45.7 MB compressed from 840.5 MB, about 18.4:1. TimescaleDB's allocated WAL was 1,056,964,608 bytes at the snapshot. QuestDB had caught up to locally durable WAL epochs 1,202 and 179 for observations and candles. Database-root sizes include overhead and are useful for workspace sizing. They are separate from retained-record sizing and from physical disk I/O. [Standard workload artifacts](https://github.com/0xSpoody/Parity/actions/runs/45806239292)

The sampled Docker I/O counters are cumulative and reset across container restarts. The archive supports phase-scoped and engine memory analysis, with actual disk throughput left unverified. The original collector omitted the GNU time client RSS files because their names had two suffixes. The corrected filter now keeps those bounded reports for future runs. The comparisons here use sampled engine memory and the Rust client's recorded generation, serialization and request timings.

## Resumption checklist

- [x] Inspect the environment, published releases, editions, licenses and candidate packages.
- [x] Start isolated native TimescaleDB 2.32.1 and QuestDB 10.2.0 and verify their reported versions.
- [x] Pin the three official Linux images and stage the shared resource configuration.
- [x] Re-run all 167 labeled PostgreSQL checks against a fresh cluster and the root Cargo verification.
- [x] Compare the base million-row native fixtures against the same exact row, revision and query oracle.
- [x] Record process-loss recovery, TimescaleDB logical restoration and QuestDB stopped-copy restoration.
- [x] Verify interrupted-writer replay on both native smoke fixtures.
- [x] Verify an old-partition correction before and after native conversion.
- [x] Verify partition retention and the scheduled 500,000/s burst locally on both Windows candidates.
- [x] Stage the private manual GitHub workflow, local audit, manifest and reproduction instructions.
- [x] Audit the 218 staged blobs, preserve 64 reference hashes and verify the initial private push.
- [x] Retrieve and preserve the first smoke failure with both successful candidate outputs.
- [x] Verify ClickHouse on Linux and pass the full three-engine smoke and restart comparison.
- [x] Verify network faults that cut off successful responses before the clients receive them.
- [x] Restore all three Linux candidates and match every observation and candle edition.
- [x] Complete the targeted chart and TimescaleDB retention comparison.
- [x] Execute the matched Linux comparison and verify the common financial and restoration gates.
- [x] Obtain approval of the initial historical engine. Phase 3 development entry remains separately gated.

Raw evidence goes in `target/phase-3r/`. Candidate startup logs, failed package attempts, native data directories, database workload JSONL and oracle checks have separate names. Tests use new labels and never recycle prior data directories.

## Execution environment

Windows 11 Home build 26300, AMD Ryzen 7 8845HS with 8 cores and 16 logical processors, 15.31 GiB installed RAM, and NTFS with 4 KiB allocation units and 101.07 GiB free at inspection. The existing PostgreSQL service listens on loopback port 5432. Evaluation uses 55430, 58812, 59000 and 58123 on loopback. Docker and Podman were absent. WSL inventory failed to finish within five seconds and no usable Linux distribution was established. Ubuntu or another supported x86-64 Linux host with Docker Engine and Compose v2 is required for the matched comparison. [ClickHouse platform support](https://clickhouse.com/support/platforms)

| Candidate | Selected Linux image with amd64 manifest digest | Native evidence and edition |
| --- | --- | --- |
| ClickHouse | `clickhouse/clickhouse-server:26.8.47.5@sha256:be098b6dafd25e479c31ec6f42c3201f8f17de428f93ef9bdd83568d16ee0d17` | Supported LTS, Apache 2.0 server. Stable 26.11.2.4 is a newer release line. Windows host has no supported native server. [LTS release](https://github.com/ClickHouse/ClickHouse/releases/tag/v26.8.47.5-lts) [License](https://github.com/ClickHouse/ClickHouse/blob/v26.8.47.5-lts/LICENSE) |
| TimescaleDB | `timescale/timescaledb:2.32.1-pg18@sha256:72838eb4cca0cad96ce524f012661c11a3ccf3749187f9c8d2f13ff37708d629` | Native 2.32.1 Community on private PostgreSQL 18.7. The Apache portion and Timescale License portion have different rights. [Release](https://github.com/timescale/timescaledb/releases/tag/2.32.1) [License terms](https://github.com/timescale/timescaledb/blob/2.32.1/LICENSE) |
| QuestDB | `questdb/questdb:10.2.0@sha256:76c078a0bbcd7c31c679cb7b4cd65e62647505c8bb56ec7aa8d6c87ca84ff193` | Native Apache 2.0 OSS Java process, using the official no-JRE jar and local JBR 25.0.4. [Release](https://github.com/questdb/questdb/releases/tag/10.2.0) [License](https://github.com/questdb/questdb/blob/10.2.0/LICENSE.txt) |

Native setup used vendor packages staged under the ignored target directory. QuestDB's packaged service launcher returned access denied and the official jar started without a service. TimescaleDB's loader could not run with the copied PostgreSQL 18.6 Windows binaries. Its release-matched PostgreSQL 18.7 copy started and loaded 2.32.1. The existing PostgreSQL service and directories were left alone.

| Native package | SHA-256 |
| --- | --- |
| QuestDB 10.2.0 Windows package, unused for execution | 22bb3cbb78b9700dd942fb0f0f989c9708092f49a8c52f23068dbc29b2374d72 |
| QuestDB 10.2.0 no-JRE package | 04998781fbdf3fb96f1112e3fbe8fd22843f490bca46ab6ce2b351c482235498 |
| TimescaleDB 2.32.1 PostgreSQL 18 Windows extension | fd0387a77c11080b865e2f584287604ae6ef34c5698721e1202cf0c3d0a0a49c |
| EDB PostgreSQL 18.7-2 portable Windows binaries, locally computed | 74f3740a2e7844118857f297c2067d226f8f2b0652de96022ce54bb27cd60a79 |

The QuestDB and TimescaleDB digests match GitHub release-asset metadata. EDB provides the Windows binaries separately from its service installer. The Compose file pins linux/amd64 manifests. [EDB binaries](https://www.enterprisedb.com/download-postgresql-binaries)

## Financial contract and dataset

Store observation evidence and candle revisions separately. A genuine trade comes from an appropriate source contract. Last-price and cumulative-volume snapshots, book bases and deltas, index values, open interest, session statistics and gaps are distinct observation classes. Keep source timestamps when available. The Rust corpus exercises eight synthetic asset groups, 4,096 instrument mappings, two candle methodologies, deterministic hot instruments, variable depth, dated specification contexts and absent fields. Two trades can share identical prices, quantities and timestamps. Every fixture observation has a distinct and stable replay identity. The production equivalent keys on source-native identity within its documented scope, or on durable capture identity plus record ordinal and generation when the provider supplies no reliable identifier.

The tables store integer fixture series and event IDs, a UTC microsecond partition timestamp, a revision, an event kind, nullable exact price and quantity coefficients and a canonical lineage payload. The lineage carries permanent instrument and listing UUIDs, source and provider, specification, original optional timestamps, full reception nanoseconds, scales, evidence quality and class-specific fields. Signed price coefficients use decimal precision 20 at scale zero and quantities use precision 39 at scale zero. These cover the signed 64-bit and 128-bit extrema respectively. Per-record scales determine units. Keep aggregate quantities separate from a cumulative provider reading and preserve volume completeness separately from a proven zero. Production requires a separate overflow policy across records and dates. The lab uses synthetic UTC sessions with explicit dates and has no default currency.

Candle identity uses the Phase 2C series scope, timeframe and interval start with calendar, session and specification context. The fixture produces 1m, 5m, 15m, 1h, daily, weekly and monthly lanes with synthetic weekday intraday sessions and aligned longer periods. Revision 3 can arrive before revision 2. Each revision is stored separately. Queries choose the highest revision first and then apply tombstones. Audit reads include all versions and their recorded times. Use bounded chart ranges and a cursor with exclusive interval start and stable identity. A snapshot edition or documented version watermark keeps pages consistent across corrections. Return gaps and source quality while preserving financial highs, lows and cumulative changes. [Phase 2C contract](PHASE_2C.md#engine-and-data-contract)

The smoke loads 2,048 observations, 2,800 candles and 400 revision rows. It submits two concurrent 128-observation subsets and replays two existing candle versions. The larger fixture offers one million observations, 155,000 candles and 22,144 correction rows. The first and last observation windows swap arrival order. A separate writer appends a contiguous prefix during chart reads. The verifier checks counts, exact rows, an independent trade-quantity sum and candle pages across lanes. Performance runs report actual rows delivered. The monthly lane deliberately stretches across centuries at this scale. That stresses partition metadata and distorts comparisons with a typical ten- to twenty-year live history. Add a fixture with the same monthly row count spread across more instruments and fewer partitions before placing an operating bound on chart planning cost.

Timescale uses time hypertables, a composite series/time index and seven-day observation and 90-day candle chunks. The Rust writer stages COPY data and inserts in a transaction with the immutable timestamp, event and revision key. ClickHouse uses monthly MergeTree partitions, series-first sparse ordering and Delta/ZSTD codecs. The staged baseline uses both insert fsync settings and query-time FINAL for exact replay before merges. Compare its cost with grouping and projections in Linux. QuestDB uses a designated UTC timestamp, monthly partitions and WAL with first-write DEDUP SKIP on the timestamp, event and revision. Measure native/Parquet partitions and secondary indexes separately. Fixture integer keys supplement UUIDs stored in the payload. Production compact keys need a durable PostgreSQL mapping and a separate measured UUID comparison. Runtime slots and recycled provider identifiers do not identify durable facts. [ClickHouse MergeTree revisions](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree) [QuestDB exact decimals](https://questdb.com/docs/query/datatypes/decimal/) [QuestDB deduplication](https://questdb.com/docs/concepts/deduplication/)

## Correctness, durability and restoration

Both Windows smoke runs matched all 5,248 observations and candle revisions and passed latest-revision and keyset queries across 14 candle lanes. The independent trade-unit sum was 2,138. The round trips covered negative values, signed extrema, volume greater than 64 bits, explicit zero, missing fields and retained submicrosecond time. Process recovery and restored databases matched the same oracle.

| Local Windows case | Immediate process restart through oracle | Backup | Restore through oracle |
| --- | --- | --- | --- |
| TimescaleDB 2.32.1 | 2.43 s, recovered the acknowledged smoke fixture | 409,801-byte logical dump in 0.43 s | New isolated database, 2.83 s |
| QuestDB 10.2.0 | 4.83 s, recovered the acknowledged smoke fixture | 601,963,563 bytes of logical file lengths in 4.14 s, with the engine stopped | New isolated root, 8.49 s |
| ClickHouse 26.8.47.5 | Requires Linux | Requires Linux | Requires Linux |

QuestDB explicitly refused managed checkpoint creation on Windows. Its stopped-copy measurement includes system data and sparse logical file lengths. The Timescale archive is a compressed logical dump. The byte counts describe different mechanisms. The smoke tests ran after successful inserts and query visibility. In a separate trial, both processes had acknowledged 1,200 of 4,000 scheduled records before the ingestion client was killed. The visible prefix matched the last acknowledgement in each case. Replaying the full batch series reconciled 6,048 observations with exact matching digests on both candidates. Faults proven to lose the response after a commit, interrupted maintenance, node loss and power interruption remain outstanding. [QuestDB checkpoint backup](https://questdb.com/docs/operations/backup/) [TimescaleDB backup and restore](https://www.tigerdata.com/docs/self-hosted/latest/backup-and-restore/)

The future consumer should acknowledge batches off the live path. Live acceptance, queue admission, local spool fsync, database acknowledgement, verified durable commit, query visibility and physical reconciliation are separate milestones. Evaluate a bounded local journal first. Persist a versioned checksummed batch, stable event IDs and capture cursor before acknowledging the spool. Advance a contiguous checkpoint only at its verified durability boundary. Resend the same payload when acknowledgement is uncertain. The lab tests exact duplicate applications. Rejecting conflicting payloads under the same immutable ID or revision across restarts requires a durable ingress check. ClickHouse can pick a different same-version duplicate after reconciliation. QuestDB SKIP and SQL conflict handling can hide conflicting values without an ingress check. Preserve evidence of each revision and report unresolved gaps.

The versioned storage boundary needs batch observation writes, batch candle and revision writes, replay receipts, scoped checkpoint and gap lookups, and bounded latest-candle, cursor-page and raw-window reads. Surface capabilities for probe, durability and retention rather than claiming common feature availability. Keep engine-specific SQL inside the adapter. Copy resolved identity and specification context before the live catalog generation is released.

An exhausted history queue must pause its own capture or record an explicit history gap and stop advancing its checkpoint. The live engine has no historical-database wait or dependency. Display coalescing cannot drop observations required for approved historical retention. Compare live update P99, gateway tails and bounded memory with representative history load and outages before adopting the consumer. The proposed process-failure RPO is zero unexplained loss under the verified durable acknowledgement contract. Exposure before capture depends on the provider replay capability. Node-loss RPO and service RTO need tested backup and replication budgets.

## Licenses, client options and security

ClickHouse OSS and QuestDB OSS are Apache 2.0 under their release licenses. TimescaleDB's Apache-only build and Community package have different availability and rights. Review the Timescale License before providing the database as a managed service or redistributing it. Community columnstore and retention features must be tested in the evaluated package. QuestDB OSS supports a manual checkpoint workflow on supported hosts, while its automated backups, built-in replication and fine-grained ACLs require the appropriate Enterprise edition. Verify the actual release and entitlement before depending on them. Database licenses do not grant exchange or provider history, retention or redistribution rights. Source grants, evidence, dataset/export scoping and entitlement policy remain Parity boundaries. [TimescaleDB license](https://github.com/timescale/timescaledb/blob/2.32.1/LICENSE) [QuestDB edition boundaries](https://questdb.com/docs/) [QuestDB backup](https://questdb.com/docs/operations/backup/)

The Linux lab uses Rust SQLx COPY and prepared reads for TimescaleDB, exact HTTP line-protocol writes and HTTP JSON reads for QuestDB, and HTTP RowBinary writes and compact JSON reads for ClickHouse. The Windows comparison used QuestDB multi-row SQL writes. PG wire compatibility does not add PostgreSQL transactions around separate QuestDB statements. QuestDB's maintained QWP client has separate throughput and error-handling characteristics. ClickHouse's official client supports RowBinary and TLS. The isolated harness restricts endpoints to loopback, accepts disposable credentials from process environment and bounds query and connection waits. Remote TLS, connection pools, role separation and production credential rotation remain unverified. No adapter enters the Parity application dependency graph. [ClickHouse Rust client](https://clickhouse.com/docs/integrations/rust) [QuestDB Rust QWP](https://questdb.com/docs/connect/clients/rust/)

| Finding | Applicability and disposition |
| --- | --- |
| ClickHouse CVE-2026-116366 | Selected 26.8.47.5 is newer than the published 26.8.36.3 fix. The selected line receives security updates. Check the exact container and its bundled dependencies before use. [Security changelog](https://clickhouse.com/docs/resources/changelogs/security-changelog) |
| PostgreSQL CVE-2026-120149 and other 18.7 release fixes | PostgreSQL 18.7 is the Timescale base in the staged image and private native run. The existing separate service was outside the test and update scope. [PostgreSQL security](https://www.postgresql.org/support/security/) |
| TimescaleDB 2.32.0 security updates and 2.32.1 maintenance fixes | Used 2.32.1 with PostgreSQL 18.7. The release repairs job scheduling with the PostgreSQL minor-version change and advises upgrading. A fresh release and container scan remains an adoption gate. [2.32.1 Release](https://github.com/timescale/timescaledb/releases/tag/2.32.1) |
| QuestDB CVE-2026-114938 assessment | Vendor reports QuestDB 7.1.4 and later unaffected in this usage. Pin and review the JVM and image separately. [Security disclosure](https://questdb.com/docs/security/vulnerabilities/) |
| RustSec RUSTSEC-2026-0543 | Local history lockfile has only the Chrono 0.4.45 maintenance warning under advisory snapshot b9b8a3c2. Prior root driver advisories and their applicability remain in the risk register. [Phase 2E review](PHASE_2E.md#dependency-advisories) |

The 26 November 2026 public GitHub advisory check found seven ClickHouse entries and four TimescaleDB entries with version ranges preceding the selected pins. QuestDB's GitHub advisory endpoint returned an empty list. Its vendor vulnerability disclosures still apply to the review. This inventory covers the published server advisories. Scan the exact deployment images and enabled Rust feature set, including bundled native libraries and the JVM, before adoption. [ClickHouse advisories](https://github.com/ClickHouse/ClickHouse/security/advisories) [TimescaleDB advisories](https://github.com/timescale/timescaledb/security/advisories) [QuestDB vendor disclosures](https://questdb.com/docs/security/vulnerabilities/)

## Native results

<!-- native-results-start -->
The native results use Windows loopback. TimescaleDB runs with synchronous commit and fsync enabled. QuestDB uses Java 25 and adaptive WAL commits. These results compare the tested adapters and configurations. ClickHouse requires a supported host.

| Candidate / load | Offer / batch | Acknowledged records/s | Batches late >5 ms | Dispatch-to-ACK p50/p95/p99/p99.9/max ms | Peak sampled parent RSS MiB |
| --- | --- | --- | --- | --- | --- |
| TimescaleDB observations | 100,000/s / 1,000 | 18,423 | 999/1,000 | 37.72 / 89.34 / 111.69 / 156.25 / 163.71 | 34.1 |
| TimescaleDB candles | 100,000/s / 1,000 | 5,381 | 154/155 | 45.21 / 516.96 / 946.64 / — / 1,222.56 | 34.1 |
| QuestDB observations | 100,000/s / 1,000 | 3,456 | 999/1,000 | 259.66 / 388.45 / 505.23 / 603.91 / 730.94 | 1205.7 |
| QuestDB candles | 100,000/s / 1,000 | 3,075 | 154/155 | 276.45 / 432.45 / 512.77 / — / 542.36 | 1205.7 |

Whole-load RSS samples cover the identified server parent. PostgreSQL backend processes, kernel file cache and other processes are outside that RSS comparison. Raw JSON retains CPU samples for the parent and client.

| Candidate / chart trial | Completed / attempted | Rows per response | After dispatch p50/p95/p99/p99.9/max ms | Scheduled p99 ms |
| --- | --- | --- | --- | --- |
| TimescaleDB chart-100 | 40/40 | 100 | 38.82 / 53.31 / 3,539.81 / — / 3,539.81 | 3,544.40 |
| TimescaleDB chart-500 | 40/40 | 500 | 41.02 / 44.19 / 3,164.04 / — / 3,164.04 | 3,179.26 |
| TimescaleDB chart-1000 | 40/40 | 1,000 | 44.01 / 50.95 / 3,302.41 / — / 3,302.41 | 3,307.78 |
| TimescaleDB chart-5000 | 40/40 | 5,000 | 683.47 / 801.20 / 3,602.75 / — / 3,602.75 | 28,750.80 |
| TimescaleDB chart-10000 | 40/40 | 10,000 | 847.94 / 933.25 / 3,838.92 / — / 3,838.92 | 35,146.57 |
| TimescaleDB chart-100000 | 3/3 | 100,000 | 1,316.60 / 4,259.23 / 4,259.23 / — / 4,259.23 | 6,842.51 |
| TimescaleDB paired-chart-1 | 1,000/1,000 | 1,000 | 73.52 / 81.22 / 95.09 / 4,896.81 / 4,916.57 | 7,280.64 |
| TimescaleDB paired-chart-2 | 1,000/1,000 | 1,000 | 72.55 / 82.10 / 95.08 / 5,087.91 / 5,121.70 | 7,338.73 |
| TimescaleDB concurrent-chart | 1,600/1,600 | 1,000 | 73.04 / 80.78 / 4,868.57 / 5,036.60 / 5,046.46 | 13,510.22 |
| QuestDB chart-100 | 40/40 | 100 | 10.40 / 23.90 / 47.16 / — / 47.16 | 61.52 |
| QuestDB chart-500 | 40/40 | 500 | 12.10 / 27.84 / 38.03 / — / 38.03 | 45.51 |
| QuestDB chart-1000 | 40/40 | 1,000 | 18.07 / 37.81 / 53.50 / — / 53.50 | 68.34 |
| QuestDB chart-5000 | 40/40 | 5,000 | 96.01 / 124.71 / 137.50 / — / 137.50 | 2,108.68 |
| QuestDB chart-10000 | 40/40 | 10,000 | 134.56 / 169.21 / 195.60 / — / 195.60 | 3,740.51 |
| QuestDB chart-100000 | 3/3 | 100,000 | 746.07 / 779.77 / 779.77 / — / 779.77 | 2,220.79 |
| QuestDB paired-chart-1 | 1,000/1,000 | 1,000 | 21.77 / 52.13 / 414.24 / 619.40 / 627.21 | 950.95 |
| QuestDB paired-chart-2 | 1,000/1,000 | 1,000 | 20.14 / 41.13 / 54.89 / 71.63 / 102.36 | 68.07 |
| QuestDB concurrent-chart | 1,600/1,600 | 1,000 | 23.57 / 46.17 / 63.09 / 102.29 / 114.01 | 97.97 |

Initially, TimescaleDB compared 1,000,000 observations, all 177,144 candle records including revisions, and passed the query oracle.

After concurrent ingestion, TimescaleDB compared 1,020,000 observations, all 177,144 candle records including revisions, and passed the query oracle.

TimescaleDB submitted 258 duplicates and 22,144 distinct correction rows in its large fixture.

TimescaleDB acknowledged 20,000 concurrent appends at 1,986/s.

TimescaleDB reported 2,301,171,392 logical file bytes after the workload, including metadata and WAL. These file lengths precede a controlled maintenance or compression trial.

TimescaleDB reported exit None in concurrent-writer. The partial output and stderr are retained.

Initially, QuestDB compared 1,000,000 observations, all 177,144 candle records including revisions, and passed the query oracle.

After concurrent ingestion, QuestDB compared 1,020,000 observations, all 177,144 candle records including revisions, and passed the query oracle.

QuestDB submitted 258 duplicates and 22,144 distinct correction rows in its large fixture.

QuestDB acknowledged 20,000 concurrent appends at 1,944/s.

QuestDB reported 1,633,742,070 logical file bytes after the workload, including metadata and WAL. These file lengths precede a controlled maintenance or compression trial.
<!-- native-results-end -->

Each run separates generation before dispatch, wall time from batch dispatch to acknowledgement, lateness against an absolute producer schedule and time for the final read-side count check. That visibility check includes its execution time. It gives an upper observation of complete visibility, with database propagation and counting time still combined. Counters do not claim durable records solely because a write API returned success. A warm client latency combines server query, socket transfer and Rust decoding. Restarting a process cannot establish cold filesystem cache. The 100,000-row chart case has only three observations per engine and reports tail fields as a descriptive sample, with little statistical weight.

The first million-row verification matched all 100 observation chunk hashes and all 16 candle-history chunk hashes between the native candidates. The exact aggregate was 23,568,722 trade units. The 100,000/s observation target was missed by both adapters. The Timescale dispatch achieved 18,423 received acknowledgements/s and the Quest PG-wire SQL path achieved 3,456/s. The 1,000-candle single-reader case observed a 44.0 ms versus 18.1 ms median respectively. Its 40-sample p99 includes the first request and reached 3.30 s versus 53.5 ms respectively. That tail alone cannot establish either engine's warm 1,000-candle p99.

The controlled 500,000/s offer scheduled 125,000 observations over 250 ms after the interrupted-writer fixture was reconciled. TimescaleDB acknowledged the burst in 5.62 s at 22,226/s. QuestDB acknowledged in 36.03 s at 3,470/s. All 125 dispatch samples arrived over 5 ms late on both adapters. Both subsequently verified all 131,048 observations including the existing prefix. Successful eventual persistence leaves the scheduled burst target unmet.

Separate server probes returned 1,000 candles on every attempt. TimescaleDB's 12 new psql sessions reported median planning of 2,794 ms and median execution of 719 ms under EXPLAIN ANALYZE with buffers, which includes instrumentation and uses fresh plans. Most measured Rust requests reuse a prepared statement within a session. QuestDB reported a median execute field of 35.1 ms across 12 HTTP requests. The engine-specific counters have different planning, execution, transfer and serialization boundaries. Keep the complete local Rust after-dispatch and scheduled measurements as the comparative client observations. The combined query and writer test ran 1,600 successful 1,000-candle requests per engine. The 2,000/s offered append reached 1,986/s with TimescaleDB and 1,944/s with QuestDB.

The separate raw-search trial used one reader and 30 scheduled requests for 100 records per class. Each returned bounded verified-format rows on both engines. P99 is the sample maximum in this 30-attempt probe. The four common quote, trade, depth and replay cases are below. Index, open-interest and session-volume scans are in the adjacent raw logs.

| 100 rows | TimescaleDB dispatch median / max | QuestDB dispatch median / max |
| --- | --- | --- |
| Quote history | 1.59 / 19.26 ms | 6.29 / 21.76 ms |
| Trade history | 1.61 / 99.43 ms | 6.58 / 22.70 ms |
| Depth bases and deltas | 1.71 / 39.69 ms | 5.25 / 22.66 ms |
| Bounded window replay | 1.38 / 46.73 ms | 11.16 / 65.27 ms |

For the QuestDB baseline, WAL logs recorded rewriting partitions during the out-of-order fixture, including one sampled 1,000-record WAL application that wrote about 22 times its input row count. That observation does not represent whole-run write amplification. The tested path generated multi-row SQL and the server logged its synthetic write statements. QWP and a quieter, equivalent server logging policy need a separate trial. The current results cannot isolate parsing, log I/O and WAL maintenance costs.

A separate co-location smoke measured the existing Phase 2A and Phase 2E binaries while TimescaleDB acknowledged 1,489 observation appends/s and ten history readers completed all 1,800 requests. Phase 2A applied the same 19,996 observations as its standalone run. The gateway completed all 100 sessions, verified all 12,500 required trades and observed 1.78 ms delivery P99. The historical oracle verified all 146,048 observations after the run. This single paired-host sample checks resource interference with independent consumers. It does not establish the overhead of an integrated durable history tap, or cover history outages and a concurrent gateway restart.

### Older partitions

One restored native smoke partition per engine was converted and verified. The Timescale columnstore experiment measured 1,949,696 bytes for the old rowstore chunk and 188,416 bytes in the reported compressed relation bytes. QuestDB's January 2005 native partition fell from 1,430,067 bytes to 107,034 reported Parquet bytes. Each read back the initial complete oracle after conversion, accepted the new fourth revision alongside a replayed older edition, and reconciled all four revisions exactly. The Timescale correction acknowledged in 45.1 ms and verified in 47.9 ms. The Quest correction acknowledged in 27.5 ms and verified in 119.2 ms, including polling. These are single-partition measurements with different physical accounting. They do not establish a general compression winner. [QuestDB Parquet partitions](https://questdb.com/docs/concepts/parquet/)

The first QuestDB retention attempt stopped at a read-side recovery check. The engine opened HTTP before the full 3,201 rows were counted. A restart probe observed 3,200 rows on the early count, then returned all four editions of the corrected candle and WAL transaction 35 at the sequencer, writer and local durable boundary. The separate retry waited for the 3,201-row oracle before applying retention. It verified 672 rows remaining, compared with 674 after TimescaleDB's chunk drop. Month and 90-day chunk boundaries explain the distinct physical deletion sets. Each removed all revisions of the January control candle and preserved the later control row exactly. The failure and retry remain in separate logs. Durable reader readiness must follow the required WAL watermark. [QuestDB WAL durability](https://questdb.com/docs/concepts/durability/)

### Capacity and candidate decision

Use allocated dataset bytes after maintenance, per class and retaining all revisions, before forecasting cost. Windows stopped-copy sizes and small archives describe startup and backup formats. The figures below are sensitivity calculations using the standard Linux observation-table snapshot. They assume 10,000 observations/s for 6.5 active hours per day, 22 trading days per month and 252 per year. That yields 234 million observations per day, 5.148 billion per month and 58.968 billion per year, before candles, WAL, backups, replicas or restore scratch space. Actual market sessions and retention depend on venue, asset, product and source permissions.

| Hosted configuration as measured | Daily observations and space | Monthly retained space | Annual retained space |
| --- | ---: | ---: | ---: |
| ClickHouse compressed active parts | 234M / 9.33 GB | 0.205 TB | 2.35 TB |
| TimescaleDB rowstore and indexes | 234M / 217.31 GB | 4.78 TB | 54.76 TB |
| QuestDB native partitions | 234M / 216.50 GB | 4.76 TB | 54.56 TB |

A 50,000/s input multiplies the estimates by five. At 100,000/s they multiply by ten. The measured compression benefits depend heavily on corpus shape, normalized lineage repetition, partition count and maintenance. Do not budget compressed TimescaleDB or QuestDB historical observations from their uncompressed measurements. The earlier 100-byte scenario remains a convenient input sensitivity.

| Hypothetical input | Daily records and space | Monthly at 22 days | Annual at 252 days |
| --- | --- | --- | --- |
| 10K/s for 6.5 hours/day | 234M / 23.4 GB | 514.8 GB | 5.90 TB |
| 50K/s for 6.5 hours/day | 1.17B / 117 GB | 2.57 TB | 29.48 TB |
| 100K/s for 6.5 hours/day | 2.34B / 234 GB | 5.15 TB | 58.97 TB |

Apply `average rate × active seconds × permitted retention × measured bytes` to trades, quotes, depth, open interest and statistics separately. Add candle rows and their revisions by interval and methodology. Add every retained replica and independent backup, and reserve measured merge and restore scratch headroom. An allowance of two full copies plus temporary space equal to half a copy is 2.5 times one retained copy before backups. Revisit depth retention first if full-depth capacity dominates, subject to source permissions and required replay semantics. Keep Parquet exports and offline DuckDB queries on a future versioned, licensed and independently restored boundary.

For a separate hypothetical candle workload, assume 100,000 finalized candles per active day and the standard fixture's 14.29% additional editions. That yields about 28.8 million stored editions over 252 days. Multiplying by observed bytes per edition gives 2.60 GB in ClickHouse parts, 36.86 GB in TimescaleDB rowstore and indexes, and 63.10 GB in QuestDB native partitions. Every additional retained edition carries storage and recovery cost. These estimates exclude ingestion journals, WAL, maintenance, metadata, archive copies, transfers and retention scoped to legal holds. At the standard snapshot, Timescale's WAL alone occupied about 1.06 GB. Size rolling logs from measured log generation, checkpoint, replication and outage history. Avoid scaling the snapshot WAL capacity as a per-row constant.

The ten-million-observation workload faces a separate time limit even if optional runner software frees enough disk. In the standard run ClickHouse verified the first million observation rows in 69.75 s and 1,148,400 post-restart observation rows in 135.56 s, excluding candle and query checks. Straight-line planning estimates based on the latter rate give about 19.7 minutes for one 10M observation pass. On the faster recovery VM, the restored observation oracle still took 81.06 s for 1,007,400 rows, equivalent to 13.4 minutes at the observed rate before candle and query checks. The code allows 12 minutes per Rust trial and 40 minutes per extended candidate, which must include multiple full oracles and restoration. The estimates depend on data, physical schema and hardware. A 10M run needs proven scratch headroom and a validated verification time budget before dispatch.

The recovery VM started with 12.51 GiB free. It reported 11.03 GiB allocated under the preinstalled Android tooling, 6.28 GiB under .NET and 3.66 GiB under GHC tooling. The benchmark uses Bash, Python, Rust and the C linker, GNU utilities, Docker and the checkout runner. Those three tool trees are unused by its job. Their combined 20.96 GiB is an upper bound on reclaimable blocks. Verify filesystem ownership and before/after available bytes before removing any confirmed unused trees on a disposable runner. Candidate-image and isolated-volume cleanup already runs between engines. This evaluation did not remove runner software or dispatch a 10M run. A second concurrent TimescaleDB copy also needs roughly 19 GB for two observation tables at the tested uncompressed bytes per row, before candles, WAL, archive and scratch headroom. The 50M and 100M sizes remain unverified. [Ubuntu runner software inventory](https://github.com/actions/runner-images/blob/main/images/ubuntu/Ubuntu2404-Readme.md) [Hosted runner specifications](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#standard-github-hosted-runners-for-private-repositories)

| Mandatory gate or workload | TimescaleDB | QuestDB | ClickHouse |
| --- | --- | --- | --- |
| Exact financial values, identical-payload retry, revision ordering and oracle | Passed Linux standard | Passed Linux standard | Passed Linux standard |
| Acknowledged restart | Passed Linux standard | Passed Linux standard | Passed Linux standard |
| Linux full archive and exact restore | Passed recovery round | Passed recovery round | Passed recovery round |
| Maintenance and corrected latest editions | Passed after restore | Passed after restore | Passed after restore |
| Exact scoped retention with concurrent readers | Passed targeted disjoint-window readers after the original deadlock | Passed recovery | Passed recovery |
| Sustained 100K/s including production-equivalent durability | Missed on hosted runner | Missed on hosted runner | Missed on hosted runner |
| Warm bounded Rust 1,000-candle p99 below 20 ms | Passed targeted read, 10.98 ms | Missed, 39.63 ms | Missed, 87.44 ms |
| Controlled cold cache, sustained mixed load and host-loss recovery | Open deployment gates | Open deployment gates | Open deployment gates |
| Supported license, retention and operational footprint | Separate Community feature review | Separate OSS versus Enterprise review | LTS-based OSS baseline |

The owner selected TimescaleDB for the first scoped history store. Exact restore, bounded chart latency, the small raw-history reads and verified retention with explicit disjoint ranges support that decision. Its logical backup and dedicated history instance fit an operational model with standard PostgreSQL tooling and separately monitored shared locks. Its measured write ceiling, broad plan cost, larger raw storage and Timescale Community license are deployment constraints. The production adoption envelope remains unverified for all evaluated configurations.

QuestDB retains the strongest write result in the standard and extended rounds and the fastest verified restore. Its bounded chart tail exceeded the target. The measured native partitions and sparse full-volume archive raise storage and backup-frequency costs. Re-evaluate it if write throughput dominates and the scoped read and operations envelope improves. ClickHouse offers the best measured table density and led the recovery runner's initial write phase. Read-time reconciliation, elevated bounded tails and the high-concurrency memory failure defer it for this initial profile. Its storage benefits warrant reconsideration if authorized retention dominates total cost and the exact query path meets operating limits. [Decision gates](decisions/0007-historical-storage-evaluation-gates.md)

## Reproduction and open gates

The standalone harness is in [experiments/history](../experiments/history). Build its locked release and generate the same source and candle stream independently of the database. The JSONL files preserve intended insertion values. Oracle digests use length-prefixed canonical records and are separately reported. Make a fresh label on every attempt to preserve earlier evidence.

```powershell
$env:CARGO_TARGET_DIR = 'target/phase-2b-verify'
cargo build --locked --release --manifest-path experiments/history/Cargo.toml
$bin = 'target/phase-2b-verify/release/parity-history-eval.exe'
& $bin dataset target/phase-3r/corpus-repro --observations 2048 --candles 2800
$quest = 'target/phase-3r/quest-tools/questdb-10.2.0-no-jre-bin'
$pg = 'target/phase-3r/pg187-lab/pgsql'
./experiments/history/bench-windows.ps1 -Candidate timescale -Tools $pg -Binary $bin -Label trial1 -Observations 1000000 -Candles 155000
./experiments/history/bench-windows.ps1 -Candidate quest -Tools $quest -Binary $bin -Label trial1 -Observations 1000000 -Candles 155000
```

Native tools are extracted without installers. Use Java 25 and the authenticated QuestDB database jar. The [Windows launcher](../experiments/history/run-windows.ps1) takes an explicit Java executable path and uses a new ignored data root. For TimescaleDB, extract EDB's version 18.7 Windows archive below the ignored directory. Copy the signed-release package's three Timescale DLL files into that extracted PostgreSQL copy's lib directory and its extension SQL and control files into its share/extension directory. Leave the installed server untouched. The [recovery supervisor](../experiments/history/recovery-windows.ps1) accepts a completed smoke label and checks the restored or restarted datasets before returning success. Its QuestDB path uses the measured stopped-copy workflow.

Run the common comparison on one dedicated x86-64 Linux host with Docker Engine and Compose v2, Rust 1.99.1 or the repository-compatible toolchain, curl, and GNU time and timeout. Start one candidate at a time. Provision a fresh, writable, quota-bounded test disk or directory for each configuration. Start with 20 GiB of dedicated free space for the million-row trial and measure actual allocated and peak bytes before 10M and 50M trials. Path ownership inside containers must permit each image's normal database account to write its data. Use matched resource caps of four CPU cores and 4 GiB of container memory. The Linux Quest configuration sets the adaptive group-commit window to zero for a strict acknowledgement trial. The measured Windows run used the default group window. Compare both settings in separate runs, and verify equivalent persistence milestones before ranking. The staged script records image IDs, disk usage and resource samples. No OS cache settings are altered. [QuestDB group-commit behavior](https://questdb.com/docs/concepts/durability/)

```bash
read -rsp "Disposable history lab password: " PARITY_HISTORY_LAB_PASSWORD
export PARITY_HISTORY_LAB_PASSWORD
export PARITY_HISTORY_LAB_DISK=/mnt/parity-history-test/run1
for engine in clickhouse timescale quest; do
  bash experiments/history/bench-linux.sh "$engine" 1000000 155000 1000 100000
done
```

Repeat with a fresh disk prefix at rates 10K, 50K, 100K and 250K and batch sizes 100, 1,000, 5,000 and 10,000. Use a separate 125,000-record, 500K/s offered burst and distinguish deadline failure from eventual count completion. Increase sizes only after disk checks. For the cold baseline use a fresh dedicated VM or isolated rebooted host with the dataset on its test disk, perform the first query before warm probes, and capture OS block I/O to confirm cache misses. The current runner measures warm and concurrent client distributions. Collect server-side query timings from EXPLAIN ANALYZE on TimescaleDB, the ClickHouse query log, and supported QuestDB telemetry for the same query shape. The timestamp, status and matching digest must survive candidate-specific maintenance.

For deployment, extend the observed process tests to restart during maintenance, host and storage failure, controlled cold reads and a restore from independent off-host storage. Validate equivalent backup and retention under continued writes at the authorized operating rate. ClickHouse's native directory backup and asynchronous restore, TimescaleDB's logical backup and restore helpers, and QuestDB's checkpoint volume each passed the isolated hosted procedure. Reproduce them with the pinned scripts and compare full restore hashes and pre-retention backups before agreeing to a retention period. [ClickHouse backup](https://clickhouse.com/docs/operations/backup/overview) [TimescaleDB backup](https://www.tigerdata.com/docs/self-hosted/latest/backup-and-restore/) [QuestDB backup](https://questdb.com/docs/operations/backup/)

Owner approval of the engine is recorded. Work beyond the limited synthetic slice still requires scope sign-off, edition and source permissions, a dedicated-host envelope for bounded reads and sustained mixed ingestion, approved retention and ingestion boundaries, approved RPO and RTO, and a research-fixture shadow rebuild with tested rollback. Confirm snapshot and backup transfer, verify off-host restore, and exercise power and node failure where their guarantees are required. Before production, verify the implemented paths and repeat recovery and rollback on the applicable topology. Run representative live-engine and gateway regressions with concurrent history reads, writes and failure. Earlier reference publication, provider access, 5,000-client tails and multi-hour endurance risks remain open. [Limited development entry](PHASE_3_SLICE.md) · [Development-entry register](PHASE_3R_DECISION_REVIEW.md#phase-3-development-entry) · [Operational risks](OPERATIONAL_RISKS.md)

## Regression verification

| Check | Evidence |
| --- | --- |
| Default project | Formatting, Clippy with warnings denied, debug and release builds, and 63 Rust tests passed |
| Retained experiments | Eight distribution and three messaging tests passed, with independent formatting and Clippy |
| New experiment | Format, Clippy with warnings denied, debug and release builds, and all four historical storage tests passed after the query and retention changes |
| PostgreSQL | 167 labels passed against an isolated test cluster with existing SQLx migration validation. Catalog backup restored into a separate database and passed its check |
| Protobuf interoperability | Official compiler generated Java, Java read Rust's exact payloads, and Rust accepted the generated subscription |
| Reference digests | All 64 SHA-256 values matched the Phase 3R checkpoint, including exact Git migration bytes and 50 original local files excluded from Git. Thirty-six native-source digests also matched older independent records. The remaining 28 lack an older independent per-file manifest. |
| Representative live regressions | Fresh Phase 2A 10K/s synthetic loopback completed 19,996 market applies from 20,000 records with no continuity loss. Fresh Phase 2E 100-client 10K/s mixed WSS completed at 2.31 ms application P99. Direct Phase 2C release operations completed with 166–292 µs P99 for 1,000-row in-memory ranges. The existing PowerShell wrapper's first attempt stopped on Cargo's stderr compile progress and was preserved. |

Phase 3R also performed the separate co-location smoke described above. A live historical consumer with spool and backpressure needs separate integration tests. No production market-data publisher, storage API, database history dependency or authoritative migration was added.
