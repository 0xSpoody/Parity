# Phase 2E performance hardening and market-session reliability

Parity keeps bounded Tokio MPSC ingress and the instrument-indexed gateway. The gateway updates existing mailbox entries in place and gives required events space by evicting replaceable display images first. It keeps binary WebSocket over TLS and Protobuf. [Publication and messaging decision](decisions/0006-gateway-publication-and-messaging.md) [Approved evaluation policy](decisions/0004-evidence-based-technology-evaluation.md)

## Verification checklist

- [x] Preserve Phase 2D measurements, reproduce paired baseline runs and checkpoint the raw samples.
- [x] Compare bounded channels, direct ownership and bounded fan-out workers.
- [x] Profile publication, routing, mailboxes and TLS delivery, and rerun the affected release workloads.
- [x] Review inherited advisories and patch the compatible active URL dependency.
- [x] Finish regression verification, Java interoperability and SHA-256 comparison.
- [x] Complete the short staged endurance smoke.
- [x] Verify continuous 30-minute completion for the final build from 30 checkpoints and a successful terminal result.
- [ ] Run representative Linux, physical Android and continuous multi-hour market-session verification. These remain separate deployment gates until executed.

## Working design

The publication owner still holds one state mutex while applying the accepted projection, assigning its watermark, reading the relevant instrument posting and updating the clients in that posting. The hot path no longer temporarily removes each connection from its hash table or removes and reinserts a replaceable item. An image remains in its original queue position with a fresh payload and source timestamp. Its original wait time still controls batching. A required message fences image replacement for the same topic. Thus active candles cannot supersede a prior completed or corrected revision across the fence. Complete depth images and incremental deltas both remain reliable. Required events preserve their order within the session, while replaceable images in independent topics can supersede an earlier image in place.

Required records can evict queued display images in the same client's mailbox when its item limit, byte limit or shared byte budget would otherwise block admission. Evictions have a separate counter. Reliable-only overflow still clears the affected subscriptions and emits a terminal resync. The global 128 MiB referenced-payload budget and default per-client 64 records and 256 KiB remain unchanged. Per-client budgets count references even if two clients share one physical buffer. TLS buffers, current-state images, socket memory and queue metadata have separate footprints. Lock-held snapshot preparation remains serialized with posting installation and watermark capture. Final Protobuf envelope framing and TLS writes take place after the lock is released.

Measured delay after the first optimization exposed an infrequent Windows batching wakeup around a timer interval. A publisher now wakes an already queued mailbox once when its window is due. When no further observation arrives, the existing timer still makes the mailbox eligible. Coalescing keeps the oldest wait deadline. Required events, authorization expiry and resync retain priority. Both the aggregate process cap and expiry check protect sessions that cease reading.

Grant identity, catalog and connection generation, subscription revision, dictionary ownership and write authorization are checked at the existing boundaries. Revoking an isolated grant sets its shared capability flag. An access that observes the flag purges queued data and returns a terminal resync. A write that passed the final authorization check before revocation can still be in progress, including during envelope encoding, TLS or kernel transmission. Shared payloads are partitioned by immutable grant identity. A new connection checks current authority. Cancellation removes its posting and pending snapshot. A restart or reattachment recovers scoped current state. Historical trades, earlier depth transitions and lost revisions still require durable replay.

## Measurement method

Windows 11 Home 10.0.26300 on an AMD Ryzen 7 8845HS with 8 cores and 16 logical processors. Rust 1.99.1 and LLVM 23.1.1, x86_64-pc-windows-msvc, optimized default release. The preserved Phase 2D executable is copied before changes. The paired comparison keeps the same producer schedule, instrument distribution, selectors, batch policy, queue bounds, TLS, normalized values and reliable trade requirement. Both producer and client use one process with IPv4 loopback. Two independent repeats report variation. The gateway benchmarking binary never connects to a native provider.

The normalized benchmark producer schedules absolute deadlines and performs a final reliable fixture marker. The marker is a quote-status frame. A client sending no evidence of completion is counted as incomplete. The mixed case has a required trade every 128 inputs. Its reference client independently validates trade continuity, scope and exact data. Logical recipient counts precede display replacement and are distinct from physical WSS frames, accepted gateway records and client-verified records. Encrypted egress is observed TCP stream payload, excluding TCP and IP headers. Scheduler samples report lateness relative to the original schedule. Measurements include partial deliveries in failed runs. The p99.9 field is omitted for inadequate sample counts.

Application latency measures verified displayed quotes. A coalesced image has no delivery latency, and first-to-last quote freshness cannot be inferred from the delivery samples alone. Client sampling keeps up to 256 latency samples per connection. Completion, sequence and reliable-trade checks run through the final marker for the entire workload. The producer schedule and actual arrival remain separate in the saved data.

Separate opt-in builds sample lock waits and holds every 127 operation calls, record projection and fan-out stages, and meter allocation calls. Core profiles retain counts for connection, subscription, poll, resize and disconnect operations. The Phase 2D tables and the instrumented before and after runs are labeled separately. Instrumentation, Tokio scheduling, other host processes and paired clients influence these timings. A 200-observation/s continuous soak also ran on the same Windows host during most after-matrix runs. Native Linux profiling remains a separate follow-up.

## Results

<!-- phase-2e-results-start -->
### Matched release runs

The published Phase 2D anchors were 2.35 ms p99 at 100 clients and 10,000 inputs/s, about 36,000 inputs/s under high contention, 99,996/s sparse at 2.47 ms p99, failed scheduled throughput at a 500,000/s offer, and required queue overflow in the 5,000-client stress run. The Phase 2D-R 64-frame global broadcast ring had already been removed in Phase 2D. Its global reader-lag failures are separate from individual mailboxes full of display records.

Repeat 1 and 2 are separate runs. Rates are scheduled input observations. Entries list verified completion over admitted sessions with failed sessions visible. Parentheses give p99 in milliseconds, including producer delay and client verification.

| Case | Before rate | Before complete (p99) | Final rate | Final complete (p99) |
| --- | --- | --- | --- | --- |
| 100 clients, hot quotes at 10K/s | 10,000 / 10,000 | 100/100 (2.28) / 100/100 (2.45) | 10,000 / 10,000 | 100/100 (1.31) / 100/100 (1.22) |
| 100 clients, sparse at 100K/s | 99,996 / 99,984 | 100/100 (2.88) / 100/100 (2.36) | 99,998 / 99,998 | 100/100 (2.16) / 100/100 (2.88) |
| 100 clients, mixed at 50K/s | 33,865 / 35,909 | 100/100 (474.21) / 100/100 (388.95) | 49,952 / 49,978 | 100/100 (38.13) / 100/100 (29.19) |
| 100 clients, mixed at 100K/s | 37,281 / 37,798 | 100/100 (1,671.55) / 100/100 (1,630.84) | 54,667 / 54,556 | 100/100 (821.52) / 100/100 (826.65) |
| 100 clients, mixed 500K/s burst | 38,446 / 35,563 | 100/100 (2,932.16) / 100/100 (3,208.15) | 52,152 / 56,255 | 100/100 (2,131.66) / 100/100 (1,957.39) |
| 5,000 clients, hot quotes at 10K/s | 450 / 367 | 975/5,000 (14,172.12) / 787/5,000 (15,582.46) | 1,089 / 938 | 5,000/5,000 (11,952.21) / 5,000/5,000 (14,768.11) |

The interim mailbox change achieved 70.8–73.0K/s in the mixed 100K/s offer, but added 13.61–15.36 ms light-load p99. Low-traffic mailboxes with few distinct keys did not often hit the batch threshold. Sampled mailbox dwell showed a roughly 16 ms Windows wake interval while synchronous projection stayed below 0.08 ms p99. The added overdue wake restores light-load freshness. It also emits more physical frames under heavy fan-out and reduces the maximum observed hot throughput to about 55K/s. The original clean-window and intermediate diagnostic attempts remain separate.

For selected paired runs, P50, P95, P99, P99.9 and maximum are listed below. Input is the normalized workload count. Accepted and logical deliveries also count the required trades and end marker where applicable. App records count only verified wire data seen by clients, including partial reads in incomplete sessions.

| Run | Input / accepted / logical | Verified records / required | Frames / wire MiB | CPU cores / RSS MiB | Late producer samples >1 ms | E2E ms p50/p95/p99/p99.9/max |
| --- | --- | --- | --- | --- | --- | --- |
| 2e-before-10k-1 | 16,000 / 16,001 / 1,155,848 | 114,212 / 0 | 110,264 / 13.91 | 4.78 / 22.40 | — | 0.61 / 1.49 / 2.28 / 3.49 / 4.80 |
| final-10k-1 | 16,000 / 16,001 / 1,155,848 | 128,591 / 0 | 124,643 / 15.70 | 5.02 / 20.64 | 2 | 0.27 / 0.79 / 1.31 / 3.23 / 3.99 |
| 2e-before-100k-1 | 100,000 / 100,782 / 7,302,737 | 187,516 / 78,100 | 86,255 / 14.53 | 3.02 / 20.46 | — | 862.87 / 1,599.44 / 1,671.55 / 1,682.96 / 1,685.30 |
| final-100k-1 | 100,000 / 100,782 / 7,302,737 | 252,788 / 78,100 | 150,272 / 22.60 | 5.38 / 20.74 | 6,242 | 389.10 / 790.63 / 821.52 / 829.37 / 830.39 |
| final-burst-1 | 125,000 / 125,977 / 9,127,299 | 318,864 / 97,600 | 190,729 / 28.59 | 5.65 / 20.53 | 7,804 | 1,057.31 / 2,052.44 / 2,131.66 / 2,146.15 / 2,147.59 |
| final-1000 | 5,000 / 5,001 / 3,675,673 | 77,252 / 0 | 18,156 / 9.96 | 4.28 / 124.07 | 11 | 27.54 / 71.46 / 101.72 / 123.28 / 157.81 |
| final-5000-1 | 2,000 / 2,001 / 7,738,890 | 326,393 / 0 | 15,273 / 109.90 | 2.17 / 1,146.18 | 125 | 2,063.04 / 6,810.28 / 11,952.21 / 13,403.91 / 14,127.39 |
| final-10000 | 1,000 / 1,001 / 7,234,637 | 41,368 / 0 | 20,244 / 22.29 | 8.23 / 518.95 | 62 | 1,351.26 / 1,795.45 / 1,841.07 / 1,888.02 / 1,903.96 |
| final-mixed-1000 | 5,000 / 5,040 / 3,714,673 | 180,676 / 39,000 | 75,736 / 18.61 | 5.02 / 123.68 | 1 | 11.07 / 29.59 / 44.46 / 68.30 / 78.03 |
| final-mixed-5000 | 3,000 / 3,024 / 10,966,869 | 288,338 / 115,000 | 138,149 / 31.93 | 5.49 / 285.80 | 5 | 113.47 / 254.86 / 339.99 / 432.36 / 490.13 |
| final-slow | 12,000 / 12,094 / 877,444 | 106,320 / 9,221 | 95,004 / 12.31 | 1.69 / 20.51 | 0 | 0.30 / 0.86 / 1.39 / 2.85 / 3,678.51 |
| final-stalled | 12,000 / 12,094 / 877,444 | 104,866 / 9,207 | 93,767 / 12.16 | 1.62 / 20.32 | 8 | 0.31 / 0.94 / 1.66 / 4.59 / 4.88 |

All 1,000 and 10,000 clients admitted simultaneously in the final scale trials. The last workload is only 1,000 input observations and its p99 is not an operating target. Both 5,000-client final runs reached the full simultaneous population, saw display pressure at the original 64-item limit, and completed without reliable overflow. Their second-scale latency means the client population passed a completion test only. The stalled and slow-reader cases intentionally leave one client incomplete. The other 99 kept their required sequences.

The separate scale workloads with an actual required-trade stream completed 1,000/1,000 at 5,000 offered inputs/s with 50 selectors and 5,000/5,000 at 1,000 offered inputs/s with ten selectors. All verified the expected 39,000 and 115,000 required trades respectively. Both workloads held the offered rate and finished with zero reliable overflows; their scheduled p99 was about 44 and 340 ms respectively. These runs establish required-trade delivery for their short schedules and do not establish a five-millisecond service limit at those populations.

The following longer runs hold the tested producer schedule with 100 simultaneous clients. Scheduled-to-verified latency samples are capped at the first 256 sampled displayed quotes per client, so this table omits a full-run client latency claim. Completion and required-trade verification cover the entire run.

| Normalized workload | Inputs / producer seconds | Achieved inputs/s | Completed | Required trades verified | Wire MiB / RSS MiB |
| --- | --- | --- | --- | --- | --- |
| Hot mixed quotes and trades | 600,000 / 60.00 | 10,000 | 100/100 | 468,700 | 589.91 / 25.04 |
| Sparse quotes | 1,500,000 / 15.00 | 100,000 | 100/100 | 0 | 95.76 / 23.25 |

### Publication synchronization and queue saturation

| Sampled operation | Before p50/p95/p99/p99.9/max µs | Final p50/p95/p99/p99.9/max µs |
| --- | --- | --- |
| publication acquire | 0.10 / 16.70 / 255.20 / — / 362.30 | 0.10 / 107.60 / 190.60 / — / 479.10 |
| publication hold | 18.80 / 37.00 / 54.50 / — / 151.10 | 7.50 / 19.90 / 29.00 / — / 171.90 |
| projection | 0.30 / 1.00 / 1.70 / — / 11.50 | 0.40 / 1.30 / 2.00 / — / 19.40 |
| current view | 0.10 / 0.40 / 0.50 / — / 1.10 | 0.20 / 0.40 / 0.70 / — / 0.80 |
| shared encode | 0.20 / 0.90 / 1.60 / — / 2.60 | 0.30 / 1.20 / 1.80 / — / 10.20 |
| fanout | 18.30 / 35.60 / 53.30 / — / 149.40 | 6.80 / 18.40 / 26.70 / — / 150.70 |
| subscription acquire | 0.10 / 0.10 / 0.10 / — / 0.10 | 0.00 / 0.00 / 0.00 / — / 0.00 |
| subscription hold | 55.30 / 55.30 / 55.30 / — / 55.30 | 82.70 / 82.70 / 82.70 / — / 82.70 |
| poll acquire | 0.10 / 909.20 / 1,984.80 / 4,484.90 / 8,061.00 | 0.20 / 203.50 / 386.80 / 795.20 / 933.10 |
| poll hold | 0.80 / 3.60 / 5.00 / 13.30 / 14.40 | 0.70 / 3.10 / 4.50 / 15.90 / 25.60 |
| disconnect hold | 5.40 / 5.40 / 5.40 / — / 5.40 | 9.10 / 9.10 / 9.10 / — / 9.10 |

The original 5K profile completed 771/5,000 with 4,154 queue overflows. All 64 recorded overflow examples were item-capped quote-status markers with zero required records pending. Mailbox bytes ranged from 2,236 to 2,292, with 64 queued items. The recorded oldest wait ranged from 4.56 to 4.56 seconds. Samples include anonymous per-run session IDs in the JSONL. The marker represented fixture completion. This run contains no normalized trade stream, so it does not establish required trade loss at 5,000 clients.

Original 5K publication hold p99 was 13.36 ms with only 16 publication samples. Reader poll acquire p99 was 26.29 ms. The 100-client profile has enough samples to show fan-out occupies the publication hold and common encoding is small. Per-client queue and scheduling pressure affected many clients at once. Initial results cannot identify an independent socket slowdown as the cause. Display shedding preserves the required completion marker, and actual required-only saturation still triggers resync in the integration tests and soak.

The final 5K timing run completed 4,996 sessions. The corresponding publication hold p99 was 17.39 ms across 16 samples. Each non-instrumented final 5K repeat recorded a separate count of display evictions and drops, 140,207 and 139,010 combined. The final non-instrumented mailbox age high-water marks were about 2.55 and 3.74 seconds, down from 14.70 seconds in the instrumented baseline. Some WSS close handshakes still reached the socket failure counter after the client had already verified the case.

| 5,000-client final timing run | Samples | Lock acquisition p99 ms | Lock hold p99 ms |
| --- | --- | --- | --- |
| Admission | 40 | 3.77 | 0.01 |
| Subscription, including snapshot construction | 40 | 7.87 | 1.87 |
| Disconnect and subscription removal | 40 | 29.62 | 22.94 |

The profiled 100-client source rotation recorded one catalog-lock acquisition of 0.1 µs and one hold of 102.5 µs. Treat it as a representative operation observation, with larger generations covered by the earlier catalog work. Grant revocation sets the capability flag independently of the publication lock. Detection and cleanup are verified in the concurrency test. Per-recipient enqueue and reference cloning share the fan-out sample. Their individual CPU costs and the kernel wake and scheduler costs were not isolated.

### Windows batching and resource costs

| Mixed window | Successful sessions | Client records | Frames | Wire MiB | E2E p99 ms | Mailbox p99 ms |
| --- | --- | --- | --- | --- | --- | --- |
| 0 | 100/100 | 264,054 | 248,046 | 31.32 | 1.41 | 2.71 |
| 1 | 100/100 | 140,980 | 124,579 | 16.11 | 1.59 | 2.84 |
| 2 | 100/100 | 90,153 | 73,710 | 9.85 | 2.22 | 3.15 |
| 5 | 100/100 | 53,970 | 37,522 | 5.39 | 5.21 | 6.40 |
| 10 | 100/100 | 41,515 | 25,100 | 3.86 | 9.98 | 11.27 |
| 20 | 100/100 | 28,894 | 12,600 | 2.31 | 12.91 | 13.98 |
| adaptive | 100/100 | 143,127 | 126,707 | 16.38 | 1.47 | 2.77 |

The final 1 ms adaptive policy stays near immediate delivery under the specified mixed 10K/s workload. Required events bypass a display wait. Larger windows raise age with fewer physical messages. Global queue occupancy and resource high-water marks are in the raw logs. Peak working set includes both endpoints and TLS, and dividing by sessions gives a paired-process average. No Windows kernel socket-memory isolation was available.

The instrumented 100-client release run recorded 2,752,675 allocation requests, 7,423 reallocations and 147.14 MiB in requested allocator bytes. Atomic instrumentation changes timing and the resulting amount of coalescing. This counts both endpoints, envelope construction and TLS allocation. The default build continues to use the system allocator.

| Stage timing | Final hot quotes 10K/s p99 µs | Final mixed 50K/s p99 µs | Final mixed 100K/s p99 µs |
| --- | --- | --- | --- |
| Scheduled deadline to actual producer dispatch | 142.50 | 37,532.90 | 821,003.80 |
| Indexed key probe before admission | 0.30 | 0.40 | 0.10 |
| Publication call including lock and fan-out | 112.10 | 183.90 | 172.00 |
| Oldest selected mailbox item's wait | 2,263.50 | 3,313.70 | 2,917.40 |
| Observation receipt to gateway frame preparation | 820.10 | 2,354.70 | 2,085.60 |
| Connection-specific envelope encoding | 2.30 | 3.00 | 2.40 |
| TLS / WSS write and flush | 64.20 | 63.70 | 54.70 |
| Scheduled deadline to client frame read | 1,309.80 | 38,123.20 | 821,511.00 |
| Reference-client decode and verification | 11.30 | 12.90 | 12.00 |
| Scheduled deadline to verified application state | 1,314.60 | 38,126.40 | 821,515.40 |

The mailbox clock keeps the original enqueue time after display replacement. Observation receipt and scheduling use the newer payload timestamps. Each percentile aggregates its own sample set, so the stage percentiles cannot be added. Producer schedule delay accounts for most of the hot 100K/s application tail.

### Actual source, market state and candles

| Source epoch | Offered / market accepted | Parse and normalize p99 µs | Market apply p99 µs | Downstream capture p99 µs | Candle apply p99 µs | Market estimate / candle budget MiB |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 30,000 / 28,402 | 11.30 | 7.30 | 21.70 | 15.60 | 0.07 / 2.79 |
| 2 | 30,000 / 28,402 | 4.90 | 7.50 | 16.90 | 20.10 | 0.07 / 2.79 |

This separate faulted pilot goes through the actual synthetic decoder, market engine, protected source adapter and candle engine. It includes chart and depth reads and subscription churn. Candle memory here is the configured conservative capacity calculation. It is separate from measured working set. Large catalog residency and overlapping generation memory retain the prior Phase 1G and Phase 2A evidence in the operational register.

The 60.14-second profiled run reattached 200 sessions across two epochs. All 200 completed attachments applied a candle and the clients verified 8,441,122 records. The synthetic source fault interval was reached for gaps, with no scheduled source disconnect inside a 30-second epoch.

### Equivalent internal channel topologies

Each queue used 8,192 total slots, a single consuming thread and either one or four producer threads. Each producer sent 250,000 ordered records of the same packet type. Tokio and Crossbeam used native blocking send and receive endpoints for this controlled comparison. Four rtrb producers used four equal rings and a fair drain, with a parking adapter on both full and empty paths. All pairs checked exact per-producer order and counts and exercised saturation and cancellation. The fixture payload is a shared static buffer. Tokio's production async receive and nonblocking authoritative try-send were retained. Isolated blocking handoff timings cannot be inserted into the production critical path without remeasurement.

| Mode / producer count | Busy million rows/s, two runs | Dispatch to dequeue p99 µs, two runs | Enqueue p99 µs, two runs | CPU s, two runs | Peak RSS MiB, two runs |
| --- | --- | --- | --- | --- | --- |
| tokio / 1 | 4.10 / 4.19 | 131.10 / 91.40 | 0.60 / 0.50 | 0.06 / 0.14 | 5.12 / 4.16 |
| tokio / 4 | 6.92 / 5.71 | 6,526.30 / 5,377.70 | 2.80 / 3.40 | 0.47 / 0.77 | 6.18 / 6.22 |
| crossbeam / 1 | 9.65 / 10.90 | 151.70 / 794.20 | 0.20 / 0.20 | 0.08 / 0.05 | 4.70 / 4.72 |
| crossbeam / 4 | 15.94 / 13.92 | 1,145.90 / 831.60 | 1.70 / 4.50 | 0.23 / 0.39 | 4.76 / 4.77 |
| ring / 1 | 12.19 / 11.51 | 692.00 / 540.50 | 0.20 / 0.30 | 0.06 / 0.03 | 4.14 / 4.14 |
| ring / 4 | 11.50 / 13.31 | 1,011.50 / 957.20 | 0.80 / 0.80 | 0.31 / 0.25 | 4.21 / 4.21 |

A separate 2.5-second idle run records dequeue call time, including any wait, and thread and CPU samples during idle.

| Mode / producer count | Idle CPU delta s | Dequeue call p99 µs | Dispatch p99.9 µs | Max dispatch µs |
| --- | --- | --- | --- | --- |
| tokio / 1 | 0.000 | 0.70 | 3,110.90 | 3,137.80 |
| tokio / 4 | 0.000 | 1.40 | 4,523.80 | 4,558.30 |
| crossbeam / 1 | 0.000 | 0.30 | 2,116.50 | 2,117.10 |
| crossbeam / 4 | 0.000 | 0.30 | 5,039.50 | 9,840.50 |
| ring / 1 | 0.000 | 0.30 | 1,531.80 | 1,559.60 |
| ring / 4 | 0.000 | 2.70 | 9,779.60 | 10,429.80 |

The queue comparison demonstrates available headroom on isolated handoff, while the profile identifies routing and synchronization as the gateway bottleneck. The alternatives add blocking thread or merge ownership and have no demonstrated end-to-end improvement of the current gateway guarantees. No busy polling or experimental queue dependency enters the production gateway. [Tokio bounded channel](https://docs.rs/tokio/1.54.1/tokio/sync/mpsc/) [Crossbeam channel](https://docs.rs/crossbeam-channel/0.5.17/crossbeam_channel/) [rtrb](https://docs.rs/rtrb/0.4.1/rtrb/)

### Direct ownership versus client-owning workers

This separate model routes the same 12,000 synthetic events, against identical ten-topic subscriptions, to one direct owner or multiple owner threads connected through bounded Tokio channels. It uses one immutable 64-byte allocation per financial record. Each worker checks ordering and counts, and the aggregate checksum reconciles across worker counts. There is no TCP, transactional subscription initialization or authorization path in this model. Reported hot and sparse routing shares differ from the WSS model.

| Clients | Workers | Recipients / required | Million recipients/s | Route completion p99 µs | CPU s / RSS MiB |
| --- | --- | --- | --- | --- | --- |
| 100 | 0 | 915,179 / 92,300 | 53.45 | 4.00 | 0.02 / 2.52 |
| 100 | 1 | 915,179 / 92,300 | 45.92 | 1,314.70 | 0.05 / 2.53 |
| 100 | 4 | 915,179 / 92,300 | 82.86 | 421.60 | 0.08 / 2.53 |
| 100 | 8 | 915,179 / 92,300 | 41.21 | 1,093.40 | 0.11 / 2.53 |
| 1000 | 0 | 9,151,779 / 923,000 | 60.89 | 38.20 | 0.16 / 2.52 |
| 1000 | 1 | 9,151,779 / 923,000 | 53.86 | 8,248.00 | 0.22 / 2.52 |
| 1000 | 4 | 9,151,779 / 923,000 | 184.92 | 2,357.40 | 0.22 / 2.52 |
| 1000 | 8 | 9,151,779 / 923,000 | 202.44 | 2,500.50 | 0.25 / 2.53 |
| 5000 | 0 | 45,758,891 / 4,615,000 | 60.26 | 133.00 | 0.77 / 5.34 |
| 5000 | 1 | 45,758,891 / 4,615,000 | 59.92 | 34,615.40 | 0.86 / 5.41 |
| 5000 | 4 | 45,758,891 / 4,615,000 | 209.25 | 10,470.60 | 0.95 / 5.77 |
| 5000 | 8 | 45,758,891 / 4,615,000 | 281.72 | 10,294.00 | 0.98 / 2.52 |

Partitioned ownership raised aggregate routing throughput at 1,000 and 5,000 clients but introduced multi-millisecond tails under simultaneous publication to all shard queues. The architecture retains direct indexed routing with user-facing recovery functions under one consistency boundary. A future sharded pilot needs bounded handoffs and a verified snapshot, permission and catalog-epoch protocol.

**Measured Windows envelope.** The clean 100-client ten-selector hot quote case at 10K/s and sparse quote case near 100K/s meet the five-millisecond delivery p99 target. For the first light run, observation receipt to frame preparation met the one-millisecond p99 target, while the oldest queued work exceeded it. The mixed 50K/s case closely follows the offer with a larger delivery tail. The 100K/s hot-rate and 500K/s scheduled burst remain outside the demonstrated envelope. High-client-count admission probes do not establish acceptable steady-state customer latency.
<!-- phase-2e-results-end -->

### Why delivery reached 340 ms with 5,000 clients

The mixed fixture admitted 5,000 clients and waited for each initial snapshot before starting the producer. Each client selected ten quote keys and the hot trade series. The three-second schedule produced 3,000 quotes and 23 trades, plus a required completion marker. The gateway routed 10.97 million logical deliveries, coalesced 10.68 million display images and emitted 138,149 WSS envelopes. The peak mailbox held six records and 1,125 referenced bytes. All 5,000 clients verified the marker and all 115,000 required trade deliveries. There were zero required overflows, display drops, forced disconnects or transport-handler failures in this case.

The original run and a separate lock-instrumented repetition give the following stage timings. They use the same host clock with different sample sets and timing boundaries. Individual rows cannot be subtracted or added to reconstruct a sample path.

| Stage | Original p99 | Profiled repeat p99 |
| --- | --- | --- |
| Producer lateness relative to its schedule | 1.52 ms | 1.79 ms |
| Producer publication calls, including projection, lock and recipient enqueue | 3.04 ms | 2.94 ms |
| Oldest item selected for a WSS envelope, measured from its first enqueue | 270.74 ms | 283.61 ms |
| Receipt-to-frame age of the oldest current payload in each sampled envelope | 233.85 ms | 242.52 ms |
| Connection-specific envelope encoding | 6.1 µs | 6.5 µs |
| Server TLS and WSS write and flush | 75.4 µs | 80.0 µs |
| Scheduled observation to client frame read | 339.98 ms | 318.83 ms |
| Client decode and verification after the read | 19.9 µs | 17.5 µs |
| Scheduled observation to verified client state | 339.99 ms | 318.85 ms |

The high tail was already present when these short mailboxes were drained. In the profiled repeat, polling the gateway's publication mutex took 2.30 ms at p99 and 8.17 ms at its sampled maximum to acquire. The largest of 24 sampled publication holds was 7.55 ms, with a 7.54 ms fan-out maximum across the same samples. The profile establishes contention and recipient work on the shared owner. Attributing the remaining latency to Tokio task scheduling, Windows timer wakeups, socket buffering or reader scheduling requires paired wake and frame traces. TLS write completion measures server work through the write and flush, with kernel delivery and client scheduling outside that boundary. The producer stayed close to its 1,000/s offer, and encoding and decoder computation each had sub-millisecond tails. Increasing mailbox capacity would leave the measured delay in short mailboxes unresolved.

## Recovery and endurance

One listener stays up throughout a soak. The fixture runs successive source epochs, fences prior sessions and dictionaries at cutover, and continues producing on a new synthetic catalog generation. Permissions are evaluated again when each client attaches. Between cutovers, clients repeatedly replace their subscriptions while consuming exact quotes, full and incremental books, active and completed candles, statistics and trades. The fault option adds source sequence gaps, provider reconnects and a deliberately unconsumed required mailbox every third epoch. The latter is a direct in-process saturation probe. The WSS slow and completely stalled clients are separate transport tests.

Source gaps can make an instrument stale until the source supplies its recovery image. An epoch change or queue loss invalidates its downstream generation. Required histories are incomplete after an explicit gap. The fixture verifies client frame sequence, dictionary scope, financial values and intended overflow, then checks membership cleanup and retained bytes. Counts are reconciled against separate checkpoints. Every 60-second epoch writes a persistent checkpoint with elapsed time, source outcomes and cleanup. The final status is separate from the checkpoint stream.

<!-- phase-2e-endurance-start -->
The 25.12-second smoke finished three epochs, 24 session openings, 40 subscription replacements, 1 forced reliable overflow and 57,598 verified records. The intentional source faults occur at 19 and 31 seconds into an epoch, so the smoke's ten-second epochs only exercise catalog changes, WSS reconnect, and the direct slow mailbox.

Interim mailbox build completed 1800.33 continuous seconds and all 30 checkpoints. It opened 240 sessions over time, verified 4,007,668 client records, and observed 240 resyncs, 3,720 subscription replacements and 10 injected slow-mailbox overflows. The source offered 360,000 records, accepted 314,670 market messages and recorded 30 synthetic provider reconnects. There were 0 client verification errors. Live sessions, active subscriptions and retained mailbox bytes were all zero after shutdown. Peak simultaneous sessions, including the direct slow probe, was 9. The longest connection establishment or reattachment took 130.90 ms. The clients logged 170 admission retries and 0 other transport endings. WSS counted 170 server-side connection-handler errors, using a separate lifecycle counter. There were 25,173 scoped upstream stale or gap controls; 240 attachments applied candle state.

The sampler reported 0.14 average logical cores and 14.88 MiB peak working set. First and last settled window median working sets were 13.28 and 14.70 MiB. First and last median handle counts were 164 and 166, with a sampled peak of 166. Peak sampled private bytes were 8.87 MiB. Observed TLS TCP egress was 314.12 MiB. The maximum individual queue was 64 items and 3,051 referenced bytes, including the forced overflow probe.

Final mailbox and wake build completed 1800.22 continuous seconds and all 30 checkpoints. It opened 240 sessions over time, verified 4,496,093 client records, and observed 240 resyncs, 3,720 subscription replacements and 10 injected slow-mailbox overflows. The source offered 360,000 records, accepted 314,670 market messages and recorded 30 synthetic provider reconnects. There were 0 client verification errors. Live sessions, active subscriptions and retained mailbox bytes were all zero after shutdown. Peak simultaneous sessions, including the direct slow probe, was 9. The longest connection establishment or reattachment took 129.90 ms. The clients logged 113 admission retries and 0 other transport endings. WSS counted 113 server-side connection-handler errors, using a separate lifecycle counter. There were 25,159 scoped upstream stale or gap controls; 240 attachments applied candle state.

The sampler reported 0.15 average logical cores and 14.41 MiB peak working set. First and last settled window median working sets were 13.05 and 14.22 MiB. First and last median handle counts were 158 and 158, with a sampled peak of 158. Peak sampled private bytes were 8.70 MiB. Observed TLS TCP egress was 357.64 MiB. The maximum individual queue was 64 items and 3,051 referenced bytes, including the forced overflow probe.

Two-hour, eight-hour and 24-hour continuous gates have no completed result. The available evidence covers a synthetic low-rate process containing both client and server endpoints.
<!-- phase-2e-endurance-end -->

Both 30-minute processes finished while the Codex session was interrupted. Each independently has checkpoints 1 through 30 in order, 12,000 source records per checkpoint, a terminal `complete=true` record and supervisor exit code zero. Final-build median handle count stayed at 158 across the early and late settled windows. Median working set rose 1.17 MiB between those windows and peak working set reached 14.41 MiB. The test demonstrates bounded cleanup at the low-rate synthetic workload. Admission retries and connection-handler errors remain visible in the report, and retries recovered within the reported reattachment bound.

## Dependency advisories

Cargo audit examined the existing lockfile with RustSec snapshot `b9b8a3c2cb1f2a3c76ab17a551193568c9f8b7a4`. Windows and Linux-target normal and build graphs were also inspected. The latter is dependency resolution evidence only.

| Advisory | Version and dependency path | Applicability and remediation |
| --- | --- | --- |
| RUSTSEC-2026-0592 | `url` 2.5.8 through SQLx core and PostgreSQL macros | The audited gateway ingress uses HTTP URI parsing and the database DSN is locally configured. Updated to `url` 2.5.9 with `form_urlencoded` 1.2.3. Affected compilation and database verification passed. [RustSec URL entry](https://rustsec.org/advisories/RUSTSEC-2026-0592.html) |
| RUSTSEC-2026-0459 | `libsqlite3-sys` 0.30.1 in the optional SQLx SQLite branch | Absent from the selected normal and build graphs. Keep the driver disabled. Before enabling it, use a SQLx/SQLite combination with the RustSec patched range of at least 0.39.0 and rerun migration and restore checks. [RustSec SQLite entry](https://rustsec.org/advisories/RUSTSEC-2026-0459.html) |
| RUSTSEC-2023-0071 | `rsa` 0.9.10 in the optional SQLx MySQL branch | Absent from the selected normal and build graphs. Keep the driver disabled. Before enabling it, use a compatible SQLx/RSA version meeting the advisory's patched range of at least 0.10.0 and verify authentication behavior. [RustSec RSA entry](https://rustsec.org/advisories/RUSTSEC-2023-0071.html) |
| RUSTSEC-2026-0543 | `chrono` 0.4.45 in Parity, SQLx and calamine | Maintenance notice on the active graph. Preserve the tested UTC, time zone and effective date behavior. A migration to a maintained time library needs separate compatibility, parsing and SQL tests. [RustSec Chrono entry](https://rustsec.org/advisories/RUSTSEC-2026-0543.html) |

The post-update root audit still reports the unused-driver advisories and the Chrono notice. It exits nonzero. There is no ignore list for these findings. Re-audit the actual deployment feature graph and chosen advisory database before exposing an authorized service.

## Regression verification

| Check | Result |
| --- | --- |
| Root formatting, Clippy across all targets and features with warnings denied, and default debug and release builds | Passed offline against the locked dependencies |
| Root Rust suite | 63 passed. This includes the 47 existing non-gateway tests, the 10 prior gateway tests, five new gateway integration tests and one new mailbox wake unit test |
| Distribution evaluation and independent messaging experiment | Both standalone crates passed formatting and Clippy with warnings denied. Eight existing transport and codec tests and three new queue tests passed |
| PostgreSQL | All 167 existing labeled checks passed in the isolated launcher |
| Backup and restore | A fresh investment workload archived 885,089 bytes in 491 ms, restored into a new isolated database in 1.88 s and matched the original table checks |
| Java interoperability | Generated Java read the Rust dictionary and exact financial values, then Rust accepted its subscription command |
| SHA-256 preservation | All 14 migration and 50 original source artifact digests matched |

The gateway suite exercises revocation racing publication and subscription changes, expired grants, pending snapshot cancellation, queued display eviction, required-only saturation, catalog replacement and aborted gateway restart. The gateway restart requires a new dictionary and initial snapshot. The clean and impaired reader workloads distinguish healthy client continuity from deliberately stalled delivery. The retained 167 PostgreSQL labels verify their normal migration and option boundaries. Optional historical workload matrices remain separate from the test suite. The gateway read and publication paths run without a database once catalog state has been installed. [Test launcher](TESTING.md) [Gateway tests](../tests/gateway.rs)

Run logs, resource samples, anonymous overflow diagnostics and the report-generation script are under `target/phase-2e/`. The Phase 2D evidence remains under `target/phase-2d/`. Files ending in `.stderr.log` and `.resources.json` describe interrupted or failed attempts alongside successful runs. The reference TLS fixture and socket listener are loopback only.

## Reproduction

Create test-only certificates with a localhost SAN using the Phase 2D certificate command, placing the files at `target/phase-2e/loopback.pem` and `target/phase-2e/loopback-key.pem`. A seven-day expiration covers the staged tests. Use a disposable local credential, kept out of the repository. The test key and run artifacts stay in ignored directories. [Phase 2D loopback certificate setup](PHASE_2D.md#local-commands)

```powershell
cargo build --locked --release --bin parity-gateway
.\scripts\bench-phase-2e.ps1 -Binary target/release/parity-gateway.exe -Prefix final -Extended
$mixed = @('benchmark','--cert','target/phase-2e/loopback.pem','--key','target/phase-2e/loopback-key.pem','--mixed','--adaptive')
.\scripts\measure-gateway.ps1 -Name mixed-1000 -LogDirectory target/phase-2e -Workload ($mixed+@('--clients','1000','--rate','5000','--observations','5000','--subscriptions','50'))
.\scripts\measure-gateway.ps1 -Name mixed-5000 -LogDirectory target/phase-2e -Workload ($mixed+@('--clients','5000','--rate','1000','--observations','3000','--subscriptions','10'))
.\scripts\measure-gateway.ps1 -Name sustained-mixed-10k -LogDirectory target/phase-2e -Workload ($mixed+@('--clients','100','--rate','10000','--observations','600000'))
.\scripts\measure-gateway.ps1 -Name sustained-sparse-100k -LogDirectory target/phase-2e -Workload @('benchmark','--cert','target/phase-2e/loopback.pem','--key','target/phase-2e/loopback-key.pem','--clients','100','--hot-percent','0','--rate','100000','--observations','1500000','--adaptive')
# Keep the Phase 2D binary at a separate path before building the new release.
.\scripts\bench-phase-2e.ps1 -Binary target/phase-2e/baseline.exe -Prefix before
cargo build --locked --release --features gateway-profile --bin parity-gateway
.\scripts\measure-gateway.ps1 -Binary target/release/parity-gateway.exe -LogDirectory target/phase-2e -Name profile-hot -Workload @('benchmark','--cert','target/phase-2e/loopback.pem','--key','target/phase-2e/loopback-key.pem','--clients','100','--rate','100000','--observations','100000','--mixed','--adaptive')
.\scripts\measure-gateway.ps1 -Binary target/release/parity-gateway.exe -LogDirectory target/phase-2e -Name profile-mixed-5000 -Workload ($mixed+@('--clients','5000','--rate','1000','--observations','3000','--subscriptions','10'))
cargo build --locked --release --manifest-path experiments/messaging/Cargo.toml
$messaging = 'experiments/messaging/target/release/parity-messaging-eval.exe'
foreach ($repeat in 1..2) {
  foreach ($mode in @('tokio','crossbeam','ring')) {
    foreach ($writers in 1,4) {
      .\scripts\measure-gateway.ps1 -Binary $messaging -LogDirectory target/phase-2e -Name "queue-$mode-$writers-$repeat" -Workload @('queue',$mode,'--producers',"$writers",'--rows','250000','--idle-ms','600')
    }
  }
}
foreach ($clients in 100,1000,5000) {
  foreach ($workers in 0,1,4,8) {
    .\scripts\measure-gateway.ps1 -Binary $messaging -LogDirectory target/phase-2e -Name "fanout-$clients-$workers" -Workload @('fanout','--clients',"$clients",'--workers',"$workers",'--events','12000')
  }
}
```

Each duration below starts one continuous process. Use a fresh default release build for the endurance run. Start with the smallest case. Pick one of the longer durations for an independent run. A prior short run does not count towards its continuous time. The process supervisor saves distinct partial and failed files on every retry.

```powershell
cargo build --locked --release --bin parity-gateway
$base = @('soak','--cert','target/phase-2e/loopback.pem','--key','target/phase-2e/loopback-key.pem','--clients','8','--rate','200','--faults')
$seconds = 1800  # Use 25, 1800, 7200, 28800 or 86400.
$epoch = if ($seconds -eq 25) { '10' } else { '60' }
.\scripts\measure-gateway.ps1 -Binary target/release/parity-gateway.exe -LogDirectory target/phase-2e -Name "session-$seconds" -TimeoutSeconds ($seconds+300) -SampleMilliseconds 5000 -Workload ($base+@('--seconds',"$seconds",'--epoch-seconds',$epoch))
```

## Linux validation

No usable Linux guest or native Linux host was available. The Windows Subsystem for Linux inventory did not return before the five-second probe deadline, and the account had no registered distribution in its observed settings. Windows Performance Recorder returned `0xc5585011` when it tried to enable the performance profiling policy. This prevented a trace and flamegraph. One Windows thread-counter sample observed 2,647 context switches/s across 19 threads. This single synthetic-process sample cannot compare candidates or attribute a bottleneck. Lock telemetry, CPU time and working set provide the Windows comparisons. Representative Linux throughput, cache behavior and socket memory remain unmeasured. [perf record](https://man7.org/linux/man-pages/man1/perf-record.1.html) [FlameGraph tool](https://www.brendangregg.com/flamegraphs.html)

On the authorized Linux test host, record CPU topology, kernel, memory, available file descriptors, ephemeral ports and performance-event access. Preserve one clean run before enabling delay. Use an isolated network namespace for an impairment rehearsal. For production comparisons, repeat with independent producer and reader hosts and a correlated latency clock. The supplied runner uses local sockets.

```bash
run="target/phase-2e/linux-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$run"
uname -a | tee "$run/kernel.txt"
lscpu | tee "$run/topology.txt"
ulimit -n | tee "$run/file-descriptors.txt"
cat /proc/sys/kernel/perf_event_paranoid /proc/sys/net/ipv4/ip_local_port_range | tee "$run/kernel-limits.txt"
CARGO_PROFILE_RELEASE_DEBUG=1 cargo build --locked --release --bin parity-gateway
export PARITY_PHASE2E_CERT="$PWD/target/phase-2e/loopback.pem"
export PARITY_PHASE2E_KEY="$PWD/target/phase-2e/loopback-key.pem"
bin="$PWD/target/release/parity-gateway"
perf stat -e task-clock,context-switches,cpu-migrations,cycles,instructions,cache-references,cache-misses \
  -o "$run/hot-stat.txt" -- "$bin" benchmark --cert "$PARITY_PHASE2E_CERT" \
  --key "$PARITY_PHASE2E_KEY" --clients 100 --rate 100000 --observations 1000000 --mixed --adaptive \
  > "$run/hot.jsonl" 2> "$run/hot.stderr.log"
perf record -F 199 --call-graph dwarf -o "$run/hot.data" -- "$bin" benchmark \
  --cert "$PARITY_PHASE2E_CERT" --key "$PARITY_PHASE2E_KEY" --clients 100 --rate 100000 \
  --observations 1000000 --mixed --adaptive > "$run/hot-profile.jsonl" 2> "$run/hot-profile.stderr.log"
perf report --stdio -i "$run/hot.data" > "$run/hot-profile.txt"
perf script -i "$run/hot.data" | stackcollapse-perf.pl | flamegraph.pl > "$run/hot-cpu.svg"
perf sched record -o "$run/mixed-5000.data" -- "$bin" benchmark \
  --cert "$PARITY_PHASE2E_CERT" --key "$PARITY_PHASE2E_KEY" --clients 5000 --rate 1000 \
  --observations 3000 --subscriptions 10 --mixed --adaptive \
  > "$run/mixed-5000.jsonl" 2> "$run/mixed-5000.stderr.log"
perf sched timehist -i "$run/mixed-5000.data" > "$run/mixed-5000-scheduling.txt"

sudo ip netns add parity-phase2e
sudo ip -n parity-phase2e link set lo up
sudo ip netns exec parity-phase2e tc qdisc replace dev lo root netem delay 15ms 2ms loss 1%
sudo ip netns exec parity-phase2e "$bin" benchmark --cert "$PARITY_PHASE2E_CERT" \
  --key "$PARITY_PHASE2E_KEY" --clients 100 --rate 10000 --observations 20000 --mixed --adaptive \
  > "$run/impaired.jsonl" 2> "$run/impaired.stderr.log"
sudo ip netns delete parity-phase2e
```

For the continuous stages run the following once per duration. Use `25` with an epoch of ten seconds for the smoke. Use `1800`, `7200`, `28800`, or `86400` with a 60-second epoch for sustained verification. While the phase command is active, use `pidstat -u -r -w -t -p PID 1` and `ss -tinm` in another terminal to record task, context switch and socket memory samples. Save observations under the same run label.

```bash
seconds=1800
epoch=60
stamp=$(date -u +%Y%m%dT%H%M%SZ)
run="target/phase-2e/linux-soak-$seconds-$stamp"
/usr/bin/time -v -o "$run.resources.txt" timeout --signal=INT --kill-after=10s "$((seconds+300))" \
  "$bin" soak --cert "$PARITY_PHASE2E_CERT" --key "$PARITY_PHASE2E_KEY" \
  --seconds "$seconds" --epoch-seconds "$epoch" --clients 8 --rate 200 --faults \
  > "$run.jsonl" 2> "$run.stderr.log"
```

Compare admission, active and peak sessions, required completeness, queue and payload memory, close reasons and first-to-last resource samples. An exit or crash before the final checkpoint remains an incomplete run. Validate native Linux and virtualized results separately. The physical Android checks for certificate trust, reconnect, process backgrounding, battery and thermal behavior remain unexecuted.

## Phase 3 boundary

Historical storage evaluation still needs authorized source use, durable series identity, exact time and quantity fields, revision and tombstone semantics, and checks for data loss and recovery across process restart. Compare ClickHouse, TimescaleDB and QuestDB using the existing storage architecture and equivalent workloads. Retain the unresolved reference, native provider, capacity and dependency qualifications in the operational register. [Storage evaluation](MARKET_DATA_STORAGE.md) [Operational risks](OPERATIONAL_RISKS.md)
