# Phase 2D-R distribution evaluation

The isolated Rust experiment compares four encrypted transports, three binary codecs, subscription indexing, shared buffers and batching. All observations are synthetic. The gateway design is recorded in [ADR 0005](decisions/0005-distribution-transport-and-encoding.md). The initial recommendation is binary WebSocket with Protobuf. QUIC stays conditional on operating evidence from Linux and physical Android.

## Scope and verification

| Check | Evidence |
| --- | --- |
| Root Rust | Formatting, Clippy with warnings denied, debug and release builds, 47 passing tests |
| PostgreSQL | 167 passing labeled checks in seven isolated test databases |
| Integrity | SHA-256 of 14 migrations and 50 inventoried source artifacts matched the Phase 2A baseline |
| Evaluation crate | Formatting, Clippy with warnings denied across all targets and features, debug and release builds, eight passing tests with default features and eight with allocation counting enabled |
| Cross-runtime | Bidirectional Rust and generated Java Protobuf and SBE over 13 record kinds. Kotlin/JVM read and compared both generated Java codecs |
| Source use | Synthetic loopback only. No market-data provider connection, data redistribution or credentials |
| Dependencies | Standalone Cargo manifest and lockfile. Root domain, provider adapter, dependencies and migrations untouched |

Pass logs are in `target/phase-2d-r/`. The root verification is in `root-*.log`. Hash results are in `hashes.log` and Java/Kotlin results are in `interop.log`. The final evaluation build and test logs use the `final-eval-*` prefix. The JSONL logs hold the samples and the resource JSON records process observations. Stderr logs preserve failed and incomplete attempts. Running `python target/phase-2d-r/write-results.py` regenerates the comparison tables in `target/phase-2d-r/results.md` from the saved UTF-8 and UTF-16 logs.

## Tested implementations

| Layer | Locked candidate | License and review |
| --- | --- | --- |
| WSS baseline | tokio-tungstenite 0.30.0, tungstenite 0.30.0 | MIT adapter, MIT OR Apache-2.0 core. The existing provider integration remains independent. [tokio-tungstenite](https://docs.rs/tokio-tungstenite/0.30.0/tokio_tungstenite/) |
| WSS candidate | tokio-websockets 0.13.3 | MIT. HTTP upgrade types remain at the edge. The crate documents its frame size and SIMD behavior. [tokio-websockets](https://docs.rs/tokio-websockets/0.13.3/tokio_websockets/) |
| QUIC reliable and hybrid | Quinn 0.11.12, quinn-proto 0.11.19, quinn-udp 0.5.16 | MIT OR Apache-2.0. Candidate uses the Tokio and rustls-ring backends. [Quinn](https://github.com/quinn-rs/quinn) |
| TLS | rustls 0.23.46 and tokio-rustls 0.26.6 with ring 0.17.14 | rustls Apache-2.0 OR ISC OR MIT and ring Apache-2.0 AND ISC. Test certificate generated in memory using rcgen 0.14.10. Client validates the hostname and trusts only that round's certificate. |
| Protobuf | prost 0.14.6 and Java protoc/runtime 4.33.5 | Apache-2.0 for prost and BSD-3-Clause for upstream Protobuf. [prost](https://docs.rs/prost/0.14.6/prost/) [Protobuf](https://protobuf.dev/) |
| FIX SBE | Aeron SBE 1.41.0 reference generator | Apache-2.0. The generated Rust codec is checked in beside the XML and the Java codec is regenerated for the interop test. [Aeron SBE](https://github.com/aeron-io/simple-binary-encoding) [FIX SBE](https://www.fixtrading.org/standards/sbe/) |
| Private fixed layout | Experiment P1, version 1 | Little-endian control using bytes 1.12.2. No external standard is claimed. |

Versioned crate docs and the SBE release history were checked during the evaluation. These candidates build with Tokio 1.54.1 and Rust 1.99.1. The listed crates have published releases and maintained source repositories at review time. Native builds were exercised on Windows x86-64. JVM interop establishes codec feasibility. Toolchain, crypto provider, OS socket features and Android ABI behavior remain release-specific. The RustSec snapshot was `b9b8a3c2cb1f2a3c76ab17a551193568c9f8b7a4`. `cargo-audit` 0.22.2 scanned 144 dependencies against 1,568 advisories and emitted no findings, including the registry yank check. The Java generator and runtime were used for fixtures and are outside the Rust lockfile audit. The evaluation uses no provider keys, plaintext bypass, trust-all verifier, WebSocket compression, or QUIC early data. [RustSec tooling](https://github.com/rustsec/rustsec/blob/main/cargo-audit/README.md)

## Financial fixture and recovery

The same typed batch feeds all three codecs. It carries catalog and session generations, a sequence, short instrument keys, UTC fixture timestamps in microseconds, exact signed scaled prices, nonnegative 128-bit scaled quantities, presence and quality bits, candle revisions, extent and observation counts. The fixture covers last price, quote, depth, active and finalized candles, correction and tombstone form, history, subscription, dictionary, snapshot, trade, invalidation and acknowledgement. The presence mask differentiates zero from missing. Java checked a present zero, a negative price and a quantity beyond 64 bits. The Rust decoder enforces the 64 KiB frame and 512-row caps, layout versions, group size, exact price-array length, scale bounds and required row invariants. QUIC frames add a big-endian length. WebSocket message boundaries supply the length on its reliable path.

The experiment uses a simplified feed schema. Its depth record carries one level. Its recovery snapshot verifies price state for the admitted fixture keys. Source authority, full depth epochs, trading-calendar context, complete candle evidence and durable history remain in the existing domain. A gateway schema needs typed projections that cover those fields where consumers require them, preserve source and instrument identity, and reject any narrowing that would lose precision. The benchmark count fields are 32-bit. Production must accommodate the existing analytics counters at their domain widths.

In every encrypted scenario, the client sends a subscription and validates a dictionary and snapshot before consuming data. Rounds replace both epochs and remap synthetic keys. The client independently decodes every frame and compares all financial fields with expected synthetic values. The server sees the client's end-of-run processing acknowledgement and sends a receipt. Truncation, foreign epochs, reliable gaps and unsettled receipts fail the completed-session count. The fixture can reestablish a snapshot on another connection. It has no durable replay store.

| Delivery class | Rules |
| --- | --- |
| Latest display | Merge complete quote images, watchlist prices, active candle display and other fully replaceable images by scoped key and monotonic version. Gap tolerance applies only when a later image is self-contained. Age continues increasing after packet loss. |
| Reliable or recoverable | Preserve subscription/dictionary changes, completed or corrected candles and tombstones, required trades, incremental depth, invalidation, history and recovery snapshots. Apply ordered reliable sequences per subscription edition and class. |
| Future order and execution | Every required notification needs stable identity, authoritative state and a durable cursor or replay path. Define application acknowledgements, idempotency, reconciliation and entitlement scopes before accepting orders. [Outbox requirements](ARCHITECTURE.md#durable-business-events-and-transactional-outbox) |

Hybrid runs send entire fixed-membership latest-image batches on a datagram lane and carry required records on the reliable lane. The experiment compares equivalent offered latest and required mixes against WSS and all-stream Quinn. Received latest frames below the applied sequence are rejected. Real subscriptions need per-key ordering and invalidation fences across lanes. A candle correction or finalization must fence any older active image for that candle. Install the new dictionary and reliable base before opening a new display lane.

## Measurement method

Windows 11 x86-64, Ryzen 7 8845HS with 8 cores and 16 logical processors, Rust 1.99.1 release mode. Each run uses one process with both client and server on loopback. Matching binary TLS 1.3 use, workload shape, source rate and client count are used for reliable comparisons. One full bidirectional QUIC stream and one WebSocket per client carry the reliable fixture. The transport tests separately demonstrate control progress on an independent QUIC stream while a bulk stream is flow-control blocked. Shared congestion and socket buffers still limit the connection.

The producer keeps absolute deadlines, even when behind, and spins for the last part of each interval. Scheduling delay ends at start of preparation. Schedule through encode ends just before dispatch. Scheduled-to-verified latency includes both, plus fan-out, framing, socket and kernel scheduling, encryption, copying, decryption, decoding and reference comparison. Microbenchmarks time encode and decode separately. The consumer samples every seventh sequence with per-client phase offsets. Latency is conditional on verified delivery. Incomplete sessions remain visible in delivery counts. The sender and receivers share a host clock. Latest-image freshness is the age of the scheduled observation when the consumer verifies it. No asynchronous clocks were compared.

Wire counters report encrypted TCP byte-stream bytes for WSS and UDP payload bytes from Quinn for QUIC. They include observed protocol overhead and omit lower-layer headers. QUIC includes transport acknowledgements and retransmission bytes observed before close. Use a capture on a physical interface to compare line utilization. Only encoded application bytes can be compared exactly between adapters from these counters. The process sampler records peak working set, sampled private bytes and cumulative CPU. Those figures cover both endpoints, verification, and spin pacing. They are an upper-scope measurement for paired lab connections. Kernel socket memory is tracked separately in the Linux follow-up.

## Results

### Codec measurements

There were 30,000 checked round trips per codec and batch size. Five timings in a cell give p50, p95, p99, p99.9 and maximum. SBE used one fixed row block for all record types. Typed SBE templates could reduce the measured footprint and need their own comparison. Protobuf and SBE both passed Rust-to-Java and Java-to-Rust value checks. Kotlin/JVM read the same fixture through both generated Java libraries. The private fixed encoding was checked in Rust.

| Codec | Rows/frame | Mean bytes/frame | Encode µs | Decode µs | Verified rows/s |
| --- | --- | --- | --- | --- | --- |
| Proto | 1 | 49.51 | 0.3 / 0.4 / 0.6 / 1.2 / 79.7 | 0.3 / 0.5 / 0.6 / 1.1 / 69.6 | 1,302,773 |
| Proto | 8 | 343.78 | 1.2 / 1.9 / 2.4 / 6.6 / 57.9 | 1.5 / 2.5 / 3.2 / 7.9 / 114.4 | 2,597,532 |
| Proto | 32 | 1,353.39 | 4.6 / 6.6 / 7.9 / 13.5 / 165.6 | 6.0 / 9.0 / 10.7 / 23.4 / 211.8 | 2,805,368 |
| Proto | 128 | 5,393.76 | 18.5 / 30.3 / 45.6 / 151.5 / 2,591.7 | 22.7 / 39.4 / 62.7 / 231.6 / 11,241.6 | 2,505,181 |
| Sbe | 1 | 144.00 | 0.1 / 0.2 / 0.2 / 0.2 / 4.1 | 0.1 / 0.2 / 0.2 / 0.3 / 8.4 | 3,050,703 |
| Sbe | 8 | 900.00 | 0.2 / 0.2 / 1.0 / 1.3 / 5.9 | 0.2 / 0.3 / 1.3 / 1.7 / 28.2 | 14,384,867 |
| Sbe | 32 | 3,492.00 | 0.5 / 0.6 / 1.0 / 1.7 / 35.0 | 0.6 / 0.7 / 1.1 / 1.3 / 74.1 | 24,809,022 |
| Sbe | 128 | 13,860.00 | 1.6 / 2.5 / 3.2 / 17.6 / 271.4 | 2.1 / 2.9 / 3.4 / 21.8 / 303.1 | 27,152,047 |
| Fixed | 1 | 136.00 | 0.1 / 0.2 / 0.2 / 0.4 / 15.5 | 0.1 / 0.2 / 0.2 / 0.4 / 8.6 | 3,057,107 |
| Fixed | 8 | 892.00 | 0.2 / 0.3 / 0.5 / 1.6 / 624.1 | 0.2 / 0.3 / 0.4 / 1.0 / 212.3 | 11,761,881 |
| Fixed | 32 | 3,484.00 | 0.7 / 1.2 / 2.3 / 13.7 / 499.8 | 0.6 / 0.9 / 1.2 / 4.1 / 809.4 | 17,134,168 |
| Fixed | 128 | 13,852.00 | 2.6 / 5.5 / 10.5 / 33.0 / 879.5 | 2.1 / 3.4 / 4.7 / 26.8 / 264.9 | 19,661,787 |

### Reliable encrypted delivery

All runs offered 20,000 logical records at 10,000/s in 2,500 eight-row frames to 100 clients. Every candidate verified two million delivered records in 250,000 frames. Goodput and bandwidth divide by process wall time including admission and cleanup. CPU and RSS include the producer, gateway and receiving clients.

| Transport / codec | Complete | Producer rows/s | Verified rows/s | Encrypted egress MiB | Egress MiB/s | CPU cores | Peak RSS MiB | Scheduled to verified ms | Latency samples |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Tungstenite / Proto | 100/100 | 10,004 | 933,959 | 88.88 | 41.50 | 6.44 | 17.19 | 0.69 / 1.48 / 2.04 / 3.15 / 5.91 | 35,714 |
| tokio-websockets / Proto | 100/100 | 10,004 | 932,119 | 88.88 | 41.42 | 5.68 | 18.02 | 0.61 / 1.31 / 1.76 / 2.77 / 4.33 | 35,714 |
| Quinn streams / Proto | 100/100 | 10,004 | 577,871 | 93.45 | 27.00 | 3.76 | 26.19 | 0.38 / 1.31 / 24.63 / 82.42 / 224.82 | 35,714 |
| Hybrid config / reliable Proto | 100/100 | 10,004 | 372,803 | 93.82 | 17.49 | 2.87 | 26.73 | 0.47 / 2.98 / 44.44 / 103.74 / 124.50 | 35,714 |
| tokio-websockets / SBE | 100/100 | 10,004 | 923,773 | 221.07 | 102.11 | 4.80 | 17.96 | 0.55 / 1.24 / 1.61 / 2.46 / 5.45 | 35,714 |
| tokio-websockets / fixed | 100/100 | 10,004 | 930,388 | 219.16 | 101.95 | 5.40 | 18.04 | 0.59 / 1.23 / 1.54 / 2.20 / 4.73 | 35,714 |

Handshake includes TLS, protocol setup and dictionary and snapshot processing. Scheduling delay measures when the producer starts preparing an observation. The next timing ends immediately before broadcast. Subtracting percentile values across those stages cannot recover an after-dispatch percentile. The harness did not collect a matched dispatch-to-client clock for every sampled event.

| Protobuf adapter | Handshake p50 / p95 / max ms | Schedule p99 / max µs | Through encode p99 / max µs |
| --- | --- | --- | --- |
| tungstenite | 23.62 / 26.11 / 27.71 | 21.6 / 363.0 | 32.2 / 420.8 |
| websockets | 20.28 / 22.37 / 23.60 | 14.2 / 59.6 | 32.1 / 93.0 |
| quinn | 202.49 / 1,024.73 / 1,026.87 | 198.9 / 1,170.4 | 203.7 / 1,590.2 |
| hybrid | 31.98 / 1,029.26 / 3,013.26 | 664.8 / 4,626.1 | 689.8 / 4,633.9 |

### Equivalent latest-state workload

Every adapter offered 10,000 latest-image rows and 10,000 reliable rows for 100 clients. The first all-stream Quinn attempt closed one reader before completion (99/100). The table reports the 100/100 repeat and includes the completed-session count. Hybrid used datagrams for the complete replaceable images. The other adapters passed both classes through their reliable lane.

| Adapter | Complete | Verified frames / records | Datagrams applied / submitted | Stale arrivals | Reliable p50 / p95 / p99 / p99.9 / max ms | Datagram p50 / p95 / p99 / p99.9 / max ms | Encrypted egress MiB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| tungstenite | 100/100 | 250,000 / 2,000,000 | 0 / 0 | 0 | 0.62 / 1.31 / 1.66 / 2.47 / 4.03 | — / — / — / — / — | 86.98 |
| websockets | 100/100 | 250,000 / 2,000,000 | 0 / 0 | 0 | 0.55 / 1.19 / 1.49 / 2.13 / 3.32 | — / — / — / — / — | 86.99 |
| quinn | 100/100 | 250,000 / 2,000,000 | 0 / 0 | 0 | 0.47 / 7.22 / 69.05 / 219.86 / 298.24 | — / — / — / — / — | 92.12 |
| hybrid | 100/100 | 248,764 / 1,990,112 | 123,764 / 125,000 | 0 | 0.39 / 1.41 / 15.51 / 66.39 / 102.07 | 0.31 / 0.89 / 4.26 / 40.23 / 77.66 | 89.89 |

### Rate, bursts and connection count

Incomplete consumers may have verified part of a stream. They are excluded from the verified-delivery totals and percentiles. RSS per pair is process peak RSS divided by offered client count. It includes the fixed process overhead and both endpoints, and excludes kernel socket memory.

| Run | Completed / offered clients | Logical rows | Producer rows/s | Verified frames | Verified rows | P99 ms | Peak RSS MiB | RSS KiB per pair |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| net-50000 | 100 / 100 | 48,000 | 50,032 | 150,000 | 4,800,000 | 3.47 | 18.81 | 192.6 |
| net-100000 | 100 / 100 | 96,000 | 100,064 | 150,000 | 9,600,000 | 8.46 | 20.58 | 210.8 |
| burst-websockets | 18 / 100 | 125,056 | 500,428 | 17,586 | 2,251,008 | 18.38 | 24.54 | 251.3 |
| burst-quinn | 2 / 100 | 125,056 | 500,435 | 1,954 | 250,112 | 11.20 | 43.09 | 441.2 |
| scale-websockets-1000 | 1,000 / 1,000 | 6,000 | 10,039 | 250,000 | 6,000,000 | 130.78 | 70.20 | 71.9 |
| scale-quinn-1000 | 515 / 1,000 | 6,000 | 10,036 | 128,750 | 3,090,000 | 937.34 | 254.09 | 260.2 |
| scale-websockets-5000 | 644 / 5,000 | 1,600 | 10,097 | 64,400 | 1,030,400 | 316.58 | 266.42 | 54.6 |
| scale-websockets-10000 | 10,000 / 10,000 | 800 | 10,195 | 500,000 | 8,000,000 | 1,771.61 | 526.13 | 53.9 |

Both 500,000/s bursts lasted about 250 ms. Most clients failed reliable continuity and needed resynchronization. The 10,000-client trial offered only 50 frames, which fit the 64-entry ring. Its p99 exceeded one second. The 5,000-client trial offered 100 frames and left most sessions incomplete. These runs do not establish a sustained connection limit.

### Fan-out, indexing and allocation

The index had 16,384 keys and 65 percent of observations hit four heavily subscribed instruments. Both index representations returned the same membership counts. Churn removes and reinserts hot postings. Payload throughput uses the first 1,000 rows and includes immutable reference cloning and dropping. Socket writes and TLS are outside this measurement.

| Clients / subscriptions | Index deliveries in 10,000 rows | Hash / compact p99 µs | Compact capacity MiB | 5,000 churn pairs ms | Individual / shared million deliveries/s | Individual / shared materialized MiB |
| --- | --- | --- | --- | --- | --- | --- |
| 100 / 10 | 650,152 | 0.3 / 0.4 | 0.39 | 0.26 | 3.66 / 52.63 | 3.19 / 0.03 |
| 1,000 / 50 | 6,510,001 | 0.2 / 0.1 | 0.64 | 1.24 | 3.94 / 60.38 | 31.93 / 0.05 |
| 5,000 / 200 | 32,709,405 | 0.1 / 0.1 | 4.50 | 1.69 | 3.90 / 60.80 | 160.45 / 0.05 |
| 10,000 / 50 | 65,098,415 | 0.1 / 0.1 | 2.62 | 4.70 | 3.78 / 63.77 | 319.29 / 0.05 |

An instrumented build separately counts Rust allocation and reallocation requests. Requested bytes count layout sizes. Refcount traffic, TLS copies and kernel memory remain outside that comparison.

| Fan-out at 1,000 clients | Allocations | Reallocations | Requested MiB | Requests/s |
| --- | --- | --- | --- | --- |
| Individual | 1,953,949 | 0 | 126.40 | 11,181,595 |
| Shared | 5,000 | 0 | 0.32 | 385,901 |

### Batching and coalescing

The in-process replay sends 10,000 mixed watchlist, chart, depth and required records at a nominal 50,000/s. Delay is simulated residence time for released records. Every policy retained 5,713 required records. Coalescing sheds previous display images after candle aggregation. The 128-row cap can cause larger windows to converge.

| Window | Frames | Released rows | Coalesced rows | Encoded bytes | P99 age ms | CPU wall ms |
| --- | --- | --- | --- | --- | --- | --- |
| 0 ms | 10,000 | 10,000 | 0 | 519,819 | 0.00 | 3.54 |
| 1 ms | 200 | 9,399 | 601 | 407,800 | 1.00 | 1.83 |
| 2 ms | 100 | 8,413 | 1,587 | 367,815 | 1.98 | 1.62 |
| 5 ms | 63 | 7,963 | 2,037 | 349,673 | 3.20 | 1.59 |
| 10 ms | 63 | 7,963 | 2,037 | 349,673 | 3.20 | 2.39 |
| 20 ms | 63 | 7,963 | 2,037 | 349,673 | 3.20 | 1.97 |
| Adaptive | 157 | 9,089 | 911 | 395,125 | 1.28 | 2.33 |

The adaptive fixture derives a 0.25 to 2 ms window from nominal arrivals. It does not estimate backlog or client freshness. The other fan-out configurations publish each window and coalescing count at their own nominal rates.

### Slow readers, recovery and endurance

One of eight clients stopped reading after snapshot acknowledgement. The other seven verified 896,000 records in 14,000 frames on each of tokio-websockets and Quinn at 50,000 offered records/s. Their p99s were 1.10 ms and 0.70 ms respectively. The silent client did not reach application acknowledgement. The queue model tests state replacement, reliable overflow, cleanup, expiry and entitlement revision. The transport suite tests untrusted TLS, WSS ping/pong and cancellation of a blocked Quinn writer.

| Sustained run | Wall seconds | Complete sessions | Verified rows | Datagrams applied / submitted | Peak RSS / private MiB | CPU cores | Egress MiB/s | Range of round reliable p99 ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| endurance-ws | 75.98 | 1,500/1,500 | 75,000,000 | 0 / 0 | 21.05 / 16.29 | 6.87 | 44.09 | 1.89–3.39 |
| endurance-hybrid | 102.72 | 1,500/1,500 | 74,742,880 | 4,655,360 / 4,687,500 | 31.36 / 26.22 | 5.71 | 32.94 | 2.70–72.52 |

Each endurance run used 15 rounds and 100 reconnecting clients per round. WSS verified 75 million reliable records. Hybrid verified 37.5 million reliable records and applied about 37.24 million lossy display records. They exercise different delivery policies. WebSocket working set settled near 20 MiB. Hybrid working set rose modestly across rounds and peaked near 31 MiB. These windows establish finite resource use and cleanup over the tested interval. A longer run is needed to distinguish allocator retention from drift with time.

### Network conditions

An opaque UDP relay on Windows forwarded encrypted packets and injected seeded loss with 0–2 ms per-packet delay variation. Nominal RTT is twice the configured minimum one-way delay. The runs used eight clients and 4,000 offered records/s unless specified. No busy LAN, impaired TCP, or physical device is represented by these numbers.

| Nominal RTT / injected loss | Complete | Forwarded / forced-drop packets | Datagrams applied / submitted | Stale arrivals | Reliable p99 ms | Datagram p99 ms |
| --- | --- | --- | --- | --- | --- | --- |
| 10 ms / 0% | 8/8 | 9,628 / 0 | 3,187 / 3,200 | 13 | 11.70 | 12.21 |
| 30 ms / 0% | 8/8 | 9,740 / 0 | 3,185 / 3,200 | 15 | 22.71 | 21.30 |
| 60 ms / 0% | 8/8 | 9,141 / 0 | 3,121 / 3,200 | 79 | 64.73 | 46.28 |
| 100 ms / 0% | 8/8 | 2,905 / 0 | 2,030 / 3,200 | 1,170 | 2,788.09 | 651.85 |
| 200 ms / 0%, diagnostic repeat | 0/8 | 1,853 / 0 | 0 / 2,672 | 0 | — | — |
| 200 ms / 0%, 2,000/s | 8/8 | 5,952 / 0 | 2,702 / 3,200 | 498 | 1,888.94 | 232.41 |
| 30 ms / 0.1% | 8/8 | 15,378 / 20 | 5,125 / 5,200 | 69 | 40.25 | 30.23 |
| 30 ms / 1% | 8/8 | 11,508 / 135 | 4,822 / 5,200 | 321 | 122.31 | 40.24 |
| 30 ms / 3% | 8/8 | 6,755 / 217 | 4,087 / 5,200 | 961 | 472.22 | 72.29 |
| 30 ms / 5% | 8/8 | 4,977 / 255 | 3,438 / 5,200 | 1,508 | 1,433.26 | 112.22 |

The first 200 ms trial reached five server-side application acknowledgements and failed its eight-session gate. The first diagnostic repeat completed zero sessions and logged peer resets. The counted relay queue did not overflow. Loss elsewhere in the host path and local timing variability still apply. At 2,000 records/s all eight reliable sessions completed. The reliable p99 was 1.889 s, with a 1.951 s maximum across 457 samples. Datagram age p99 was 232.41 ms and 2,702 of 3,200 datagrams were applied. These samples do not support a p99.9 estimate.

At 100% injected UDP loss, QUIC admission hit a five-second deadline and the process exited after 5.34 s. A separately started WebSocket run completed three of three sessions and verified all 1,440 deliveries. Its median handshake through snapshot was 2.20 ms, with a 2.25 ms maximum. The UDP relay blackholed QUIC traffic in the first run. TCP was available for the second run. The test measured manual recovery and did not measure an automatic fallback timer.

### Interpretation

Both WSS libraries had similar encrypted bandwidth and lower reliable tails in this Windows workload. `tokio-websockets` used fewer sampled CPU cores in the paired run and showed a modest tail advantage. That result leaves `tokio-tungstenite` a reasonable initial baseline given the repository's existing WebSocket library experience and the need for repeatable Linux measurements. Quinn used fewer average CPU cores and had a faster median, with higher RSS, less predictable admission and higher reliable tails. Protobuf reduced eight-row mean payload size by about 62% compared with this SBE schema. SBE and the fixed format reduced codec time. Use Protobuf initially, keep the frame and codec interfaces independent, and revisit Quinn and typed SBE using matched Linux endpoints and physical-device recovery, power and thermal tests.


## Failure analysis and saved attempts

The diagnostic reruns added ring-lag counters and classified read and write failures by phase. They used the original fixture, scheduling, queue limits and delivery semantics. The table reports original and diagnostic trials separately.

| Attempt | Complete | Client failure | Direct server evidence |
| --- | --- | --- | --- |
| Reliable Quinn, mixed latest/required, original | 99/100 | First incomplete client read ended in `unexpected end of file` | Exit 1 after 5.36 s. Per-session phase and lag counters were absent. |
| Reliable Quinn, mixed latest/required, saved repeat | 100/100 | None | Two million verified records. Reliable p99 69.05 ms. |
| Reliable Quinn, mixed latest/required, diagnostic repeat | 100/100 | None | Zero lagged sessions, write deadlines and server errors. Reliable p99 41.19 ms. |
| WSS burst, original / diagnostic | 18/100 / 10/100 | Data reads ended during delivery. The first diagnostic error was `expected binary`. | Diagnostic run recorded 90 lagging cursors and 651 skipped ring slots, with zero reliable-write deadlines or server errors. |
| Quinn burst, original / diagnostic | 2/100 / 0/100 | Data reads ended during delivery. The first diagnostic error was `unexpected end of file`. | Diagnostic run recorded 100 lagging cursors and 25,830 skipped ring slots, with zero reliable-write deadlines or server errors. |
| Hybrid, 200 ms nominal RTT, 4,000/s, original / first repeat / instrumented repeat | 5/8 / 0/8 / 1/8 | First logged a peer reset. Instrumented repeat recorded six data-read deadlines and one read failure. | Seven lagged ring cursors, 377 skipped ring slots, zero write deadlines, zero explicit relay drops and zero relay queue overflows in the instrumented repeat. |

**Burst.** The producer met the 500,000-record/s offer. Each 128-row frame was encoded once, then published to a nonblocking Tokio broadcast ring. At the offered rate 64 frames represent about 16 ms of production. A worker that falls more than a ring's worth behind gets a lag error and closes the session. Clients then see the transport-specific close or EOF and never acknowledge a complete reliable sequence. The instrumented counts show queue exhaustion in both adapters. Per-client writer progress depends on transport readiness, shared CPU scheduling, crypto and the same-process client workload. The experiment counters cannot allocate that lag among those contributors. The measured failures establish overload of the combined harness and its queue budget, with no evidence of a codec or financial mismatch.

**Intermittent Quinn close.** The harness call paths can report EOF when a lagging worker finishes its stream, or when the peer closes before a read or final receipt completes. The original `latest-quinn-first.stderr.log` has neither the cursor outcome nor the read phase. The 99/100 result remains a failed gate with an unattributed closure. The two complete repeats confirm that the fixture can finish and preserve its required sequence. Both had high reliable tails. No individual replay of that original EOF is available.

**200 ms nominal RTT.** The instrumented test establishes that seven delivery workers fell behind the same shared ring. At 4,000 rows/s and eight rows per slot, the ring represents about 128 ms of production. Delayed reliable writes and servicing the network relay share the same local event loop resources. Transport congestion and flow control can slow progress well before a write deadline. The relay's counters cannot distinguish socket-level unobserved drops from scheduling or transport effects upstream of the ring. The 2,000/s result doubles the ring's nominal time coverage and completes, but its 1.889 s reliable p99 remains a material constraint. Independent Linux endpoints, packet capture and per-stage timing are required to separate these effects.

`latest-quinn-first.*`, `burst-*`, `udp-delay-100*`, `udp-blackhole.*`, `diagnostic-*` and both matrix checkpoint logs preserve the initial failures and follow-up evidence under `target/phase-2d-r/`. The first Windows sampler also misreported some successful process exits as blank before its process handle fix. Those entries remain in `matrix-checkpoints.log`. The report uses verified JSON and final exit records for successful claims. The resumed sampler retains both original and subsequent attempts when names collide.

## Implementation design

1. Project existing normalized observations and feed invalidation into a small set of typed public market events. Use existing quote/depth snapshots and quality flags from `market_data` and `analytics::Notice` with `CandleKey`, revision and gap metadata. Keep the existing ingestion and analytical pipelines in-process. Use an explicit bounded handoff with continuity signaling. A distribution overflow invalidates only affected distribution cursors. Candle aggregation still sees every upstream observation.
2. Resolve canonical instrument and listing identities against a pinned runtime catalog on subscription. Authorize the source, market, capability, intended use and instrument set on admission. Use an immutable permission snapshot with expiry and revision. On expiry, revocation or catalog replacement stop queueing data, fence queued writes and invalidate affected subscriptions. Hot writes use prepared context and do not query PostgreSQL.
3. Maintain generation-keyed instrument postings with sorted client or subscription handles and a reverse membership list for disconnect cleanup. Use the compact outer array where the runtime key space remains dense enough. Use sparse hashing for a sparse key universe. Update indexes atomically on membership changes. Bound client count, subscription count and churn. Evaluate bitmaps only if high-cardinality membership is hot and next-scale churn measurements justify them.
4. Use a fair bounded scheduler. Give control and reliable records a limited write quantum per client, then take eligible display work. Allow an adaptive display window capped by a measured freshness budget. For an initial test setting use at most 2 ms, 128 display rows, and a lower frame budget for QUIC. Give finalized candles, corrections, recovery and generation changes immediate or explicitly bounded draining. Coalesce by resolved key, type and timeframe within the same validity epoch.
5. Share immutable Protobuf buffers only across equivalent schema version, catalog/session and entitlement context, subscription revision and delivery class. Where the cursor is connection-specific, put it in separate framing or retain a distinct cohort. Shared buffers still incur refcount traffic, framing and encrypted socket writes. Model per-client capacity in both referenced bytes and items even if bytes are physically shared. An initial hypothesis is 64 items and 256 KiB of outstanding payload per client outside kernel buffers. Enforce process and cohort budgets, measure watermarks, and size with Linux and mobile evidence. Keep control acknowledgements, frame decoding and stream authentication bounded.
6. Assign reliable sequence numbers after filtering for the authorized subscription. Pin a snapshot and its high-water mark while collecting bounded deltas. Verify dictionary edition, snapshot acknowledgement and contiguous reliable application before exposing state. Publish an invalidation or close the session if a required enqueue or write cannot complete. The consumer discards stale state, reopens with current authority and requests a snapshot plus a replay range when retained. An unavailable trade or correction range stays explicitly incomplete. Application ACKs denote the specified application checkpoint. Use durable cursors only with a named durable boundary.
7. Keep the initial adapter interchangeable behind frame send, receive and close operations. WSS supports TLS, binary frames, an application version, heartbeat and close timeouts. Keep progressive rate limiting and authorization outside the framing library. If adopted later, add QUIC control and recovery streams with limited windows and priorities, plus MTU-limited replaceable display datagrams. Use a fresh application session when falling back from UDP to WSS. Rebinding and migration need explicit platform checks and freshness fences.

QUIC stream flow control is separate from connection-level congestion and receive limits. Priorities influence local send scheduling. They cannot make an exhausted connection writable. Quinn exposes endpoint rebinding and transport stats for NAT, socket and path investigation. QUIC path validation, MTU discovery, filtered UDP, loss of path, and mobile power use still require controlled trials. A WebSocket has one ordered TCP byte stream. Prioritize before enqueue and prove acceptable head-of-line delays with the intended frame sizes. [RFC 9000](https://www.rfc-editor.org/rfc/rfc9000) [RFC 9221](https://www.rfc-editor.org/rfc/rfc9221) [Quinn Endpoint](https://docs.rs/quinn/0.11.12/quinn/struct.Endpoint.html)

## Platform follow-up

The experiment used Windows loopback, with a local UDP relay for the impairment tests. WSL inventory did not respond within the probe deadline. A physical Linux server, separate LAN clients and Android phones were unavailable. Two-process or multi-host timing needs independent clocks with measured synchronization error or a round-trip timing mode. A multi-host fixture also needs a bench-only fixed bind address, an explicitly distributed test CA, client admission and a server-side scheduling trace. Its security model and wire payloads should match these runs.

For same-host Linux replay build the isolated experiment and use a disposable network namespace. These commands modify only the named test namespace. Run a clean sample before applying the qdisc. Each `delay` on the loopback egress emulates one direction. Validate the induced RTT separately. [ip-netns](https://man7.org/linux/man-pages/man8/ip-netns.8.html) [tc-netem](https://man7.org/linux/man-pages/man8/tc-netem.8.html)

```bash
cargo build --release --locked --manifest-path experiments/distribution/Cargo.toml
bin="$PWD/experiments/distribution/target/release/parity-distribution-eval"
sudo ip netns add parity-eval
sudo ip -n parity-eval link set lo up
sudo ip netns exec parity-eval "$bin" net --mode websockets --clients 100 --frames 1100 --rate 10000 --require-all
for delay in 5 15 30 50 100; do
  for loss in 0.1 1 3 5; do
    sudo ip netns exec parity-eval tc qdisc replace dev lo root netem       delay "${delay}ms" 2ms loss "${loss}%" rate 100mbit limit 10000
    for mode in tungstenite websockets quinn hybrid; do
      sudo ip netns exec parity-eval "$bin" net --mode "$mode" --latest --clients 100         --frames 1100 --batch 8 --rate 10000 > "phase-2d-r-${mode}-${delay}-${loss}.jsonl"
    done
  done
done
sudo ip netns exec parity-eval tc qdisc del dev lo root
sudo ip netns exec parity-eval iptables -I OUTPUT -p udp -j DROP
sudo ip netns exec parity-eval "$bin" net --mode quinn --clients 8 --frames 60
sudo ip netns exec parity-eval "$bin" net --mode websockets --clients 8 --frames 60 --require-all
sudo ip netns exec parity-eval iptables -D OUTPUT -p udp -j DROP
sudo ip netns exec parity-eval sysctl -w 'net.ipv4.ip_local_port_range=1024 65535'
for clients in 50000 100000; do
  sudo ip netns exec parity-eval bash -c 'ulimit -n 262144 && exec "$@"' bash "$bin"     net --mode websockets --tcp-source-addresses 8 --clients "$clients" --frames 50     --batch 16 --rate 10000 > "phase-2d-r-scale-${clients}.jsonl"
done
sudo ip netns delete parity-eval
```

Observe kernel memory with `sudo ip netns exec parity-eval ss -tinm` and `ss -uinm` from another terminal while running the lab. Use `/usr/bin/time -v` and repeated `pidstat -r -u -p PID 1` for peak RSS and process scheduling. Test path changes with a pair of veth paths when a separate client process exists. Withdraw one path during a session, restore a working path or force a new epoch, and reconcile continuity against the required stream. Controlled UDP blackhole should lead to a bounded reconnect through WSS.

For Android, use OkHttp binary WebSocket as the platform candidate. Its client ownership should follow the foreground session and close when display subscriptions are no longer authorized. Use one JNI crossing per bounded native batch if prototyping raw Quinn on ARM64. Keep transport threads in Rust, give buffers explicit ownership, and release them on cancellation, callback exceptions and activity teardown. Cronet supports HTTP/3 via HTTP APIs and cannot be assumed to interoperate with the experiment's raw QUIC ALPN. [OkHttp project](https://github.com/square/okhttp) [Android Cronet](https://developer.android.com/develop/connectivity/cronet) [Android NDK build setup](https://developer.android.com/ndk/guides/other_build_systems)

For a physical-device probe build a separate minimal signed test APK with `arm64-v8a` native libraries. Build Rust with `rustup target add aarch64-linux-android` and the NDK's `aarch64-linux-android<minSdk>-clang` linker. Use a valid bench CA for either transport. On an authorized device use `adb devices -l`, `adb shell getprop ro.product.cpu.abi`, `adb install -r probe.apk`, `adb shell dumpsys meminfo <probe-package>`, `adb shell dumpsys batterystats <probe-package>` and `adb shell dumpsys thermalservice`. Compare APK bytes, foreground/background lifecycle, Wi-Fi to cellular transition, revocation while backgrounded, sleep and restart, trust rejection, reconnect time and cleanup. Log verified records and required gaps on both transports and measure power and temperature over the same sustained workload. No APK or JNI library was produced in this evaluation.

## Reproducing the evaluation

Run the Windows commands from the repository root. The harness listens on loopback, creates its own ephemeral certificates and requires no PostgreSQL or provider credentials.

```powershell
$manifest = 'experiments/distribution/Cargo.toml'
cargo fmt --manifest-path $manifest -- --check
cargo clippy --manifest-path $manifest --locked --offline --all-targets --all-features -- -D warnings
cargo build --manifest-path $manifest --locked --offline
cargo test --manifest-path $manifest --locked --offline
cargo build --manifest-path $manifest --locked --offline --release
.\scripts\measure-distribution.ps1 -Name codecs -Workload @('codecs','--iterations','30000')
.\scripts\measure-distribution.ps1 -Name fanout-1000 -Workload @('fanout','--clients','1000','--subscriptions','50','--rows','10000','--rate','50000')
foreach ($mode in @('tungstenite','websockets','quinn','hybrid')) {
  .\scripts\measure-distribution.ps1 -Name "net-$mode" -Workload @('net','--mode',$mode,'--clients','100','--frames','2500','--batch','8','--rate','10000','--require-all')
  .\scripts\measure-distribution.ps1 -Name "latest-$mode" -Workload @('net','--mode',$mode,'--clients','100','--frames','2500','--batch','8','--rate','10000','--latest','--require-all')
}
.\scripts\measure-distribution.ps1 -Name slow-websockets -Workload @('net','--mode','websockets','--clients','8','--frames','2000','--batch','64','--rate','50000','--slow','--require-all')
.\scripts\measure-distribution.ps1 -Name udp-loss-30 -Workload @('net','--mode','hybrid','--clients','8','--frames','1300','--batch','8','--rate','4000','--latest','--one-way-ms','15','--jitter-ms','2','--loss-permille','30','--require-all')
.\scripts\measure-distribution.ps1 -Name endurance-ws -Workload @('net','--mode','websockets','--clients','100','--frames','6250','--batch','8','--rate','10000','--rounds','15','--require-all')
.\scripts\measure-distribution.ps1 -Name endurance-hybrid -Workload @('net','--mode','hybrid','--clients','100','--frames','6250','--batch','8','--rate','10000','--rounds','15','--latest','--require-all')
cargo build --manifest-path $manifest --locked --offline --release --features allocations --target-dir target/phase-2d-r/alloc
& target/phase-2d-r/alloc/release/parity-distribution-eval.exe fanout --clients 1000 --subscriptions 50 --rows 10000 --rate 50000
```

For a longer synthetic run raise the sampler timeout and repeat bounded rounds. The sampler writes per-round JSON and a final resource summary. Completed measurement rounds emit counters even when the continuity gate fails. Admission failures and process interruptions before a round report are captured in stderr and the supervisor summary. Reusing a name produces separately timestamped files. The workload remains synthetic.

For generated Java or Kotlin, put the Aeron SBE 1.41.0 all-in-one JAR, protoc 4.33.5 Windows binary and its Java 4.33.5 runtime JAR in the tools directory. Use a JDK and Kotlin compiler installed locally. A JVM runtime was used for this run. The generators can be downloaded from the respective publisher. [SBE releases](https://github.com/aeron-io/simple-binary-encoding/releases) [Protobuf releases](https://github.com/protocolbuffers/protobuf/releases)

```powershell
$run = "$PWD/target/phase-2d-r"
$tools = "$run/tools"
$jar = "$tools/sbe-all-1.41.0.jar"
$runtime = "$jar;$tools/protobuf-java.jar"
$schema = 'experiments/distribution/schema'
$bin = 'experiments/distribution/target/release/parity-distribution-eval.exe'
New-Item -ItemType Directory -Force "$run/proto-java","$run/sbe-java","$run/sbe-rust","$run/java-classes" | Out-Null
java "-Dsbe.output.dir=$run/sbe-java" -Dsbe.target.language=Java -jar $jar "$schema/batch.xml"
java "-Dsbe.output.dir=$run/sbe-rust" -Dsbe.target.language=Rust -jar $jar "$schema/batch.xml"
& "$tools/protoc.exe" "--proto_path=$schema" "--java_out=$run/proto-java" "$schema/batch.proto"
$sources = @(Get-ChildItem "$run/sbe-java","$run/proto-java" -Filter '*.java' -Recurse | ForEach-Object FullName)
javac -cp $runtime -d "$run/java-classes" @sources experiments/distribution/java/Interop.java
& $bin fixtures "$run/interop"
java --add-opens java.base/jdk.internal.misc=ALL-UNNAMED -cp "$runtime;$run/java-classes" Interop "$run/interop"
& $bin fixtures "$run/interop" --verify-java
$kotlin = $env:KOTLIN_HOME
java -cp "$kotlin/lib/*" org.jetbrains.kotlin.cli.jvm.K2JVMCompiler -kotlin-home $kotlin -cp "$runtime;$run/java-classes" -d "$run/java-classes" experiments/distribution/java/InteropKotlin.kt
java --add-opens java.base/jdk.internal.misc=ALL-UNNAMED -cp "$runtime;$run/java-classes;$kotlin/lib/kotlin-stdlib.jar" InteropKotlinKt "$run/interop"
```
