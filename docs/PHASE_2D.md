# Phase 2D real-time distribution gateway

The initial Parity gateway uses binary WebSocket over TLS 1.3 with tokio-tungstenite and Protobuf with prost. The isolated listener accepts synthetic data and PAR2 replay only. It requires an explicit pilot credential and bound permissions. Phase 2D-R's alternative implementations, evidence, and failure artifacts remain separate. [Decision](decisions/0005-distribution-transport-and-encoding.md) [Evaluation](PHASE_2D_R.md)

## Verification checklist

- [x] Implement the versioned contract, indexed distribution, bounded mailboxes, and loopback TLS transport.
- [x] Exercise financial precision, subscription changes, entitlement isolation, snapshots, and recovery in gateway tests.
- [x] Run formatting, Clippy with warnings denied, debug and release builds, 47 existing Rust tests, 10 gateway tests, and 167 isolated PostgreSQL checks.
- [x] Re-run all eight Phase 2D-R evaluation tests and reconcile SHA-256 for 14 migrations and 50 original source artifacts.
- [x] Persist release benchmark, concurrency, and bounded endurance results.
- [x] Verify independently generated Protobuf 4.33.5 Java bindings in both directions.

## Architecture

The authoritative market-data writer still validates normalized input and timing, and analytics still owns session-aware aggregation and historical revisions. The gateway takes typed `Binding`, `Quote`, depth images and changes, trade facts, and `analytics::Notice`. The bounded feed handoff uses `try_send` after the market apply. Downstream congestion cannot wait on a client or on the hub mutex inside the market writer's callback. Downstream ingress loss invalidates the gateway epoch and requires an explicit replacement and new snapshot handoff. The application host surfaces upstream gaps separately. The protocol and WSS layers are outside the existing financial types. No database queries are needed on publication or the subscription data path.

`Directory` prepares a bounded subset of canonical instrument and listing UUIDs, source provider/dataset/stream, field or candle timeframe, exact specification precision, optional series context and generation. The catalog-backed constructor pins the currently usable generation while building descriptors and checks the immutable store on operation. The installed view has a monotonic validity deadline, which includes the earliest binding boundary. Replacement closes old sessions and discards old mailboxes. A queued old binding fails equality even if a compact key is reused or a new effective projection has the same durable publication number. Neither the reference client nor public messages use native provider tokens. Re-resolution after a scheduled catalog change, reassignment or expiry belongs to the upstream catalog adapter.

A dense vector of postings indexes registered keys. Each posting only contains the subscribed connection IDs. A reverse list removes a connection's memberships on replacement, loss, or disconnect. The hub currently serializes subscription commits, state projection and indexed fan-out behind one short-lived state mutex. WSS sends and envelope encoding run after releasing it. A hot posting still visits all matched subscribers. Measure and shard only when profiles justify the added consistency cost.

Each session has a byte- and item-bounded mailbox and one pending initial snapshot. Display coalescing applies to complete quote images, session statistics and active candle state. Full depth images are ordered with incremental updates in this implementation, so a delta always has its image base. Reliable trade, depth, finalized candle, correction, reset and stale events retain queue order. A correction tombstone is explicit. A reliable event fences replacement of preceding images for its slot. Display overload increments drop or replacement counters. If a required record will exceed its byte or item limit, the server releases the affected subscriptions, queues a terminal resynchronization control, and closes. The reference client also invalidates on a gap, unknown generation, bad value or incomplete transport. No client needs a cursor into a shared global frame ring.

### Snapshot, update and recovery contract

A replacement subscription enumerates permanent identities and fields under its next revision. Duplicate requests, unauthorized source/field combinations and unsupported selectors fail admission. Inside the same serialized state step, the server builds a sorted dictionary and coherent snapshot at a watermark, installs the postings, and removes the old queue. The first envelope for a revision has sequence zero and carries the dictionary plus the snapshot. The client verifies and installs the dictionary before interpreting records. Subsequent batches have contiguous per-revision sequence numbers. Publication after snapshot capture sits behind that control frame. A reconnect uses a fresh instance-scoped connection UUID and a new sequence/revision space. No live delivery awaits a PostgreSQL round trip.

The dictionary is a permitted, session-specific subset of compact keys whose definitions come from the catalog generation. One wire key identifies a route and field. A candle dictionary entry also names the series method, calendar, calendar revision, session kind, and specification. A queued payload can be shared across clients with the same immutable grant object and compatible scope and format. Per-client sequence, revision, connection UUID and framing remain in the outer envelope. Shared bytes avoid repeated record encoding and are copied into the Protobuf envelope before TLS. No zero-copy network behavior is assumed.

The current snapshot includes the latest locally projected state, the newest candle for each registered timeframe, and explicit stale controls when applicable. It carries a false historical-completeness flag. It cannot recover missed trades or old candle revisions for which the authoritative history is unavailable. Upstream gaps keep their own status and time extent. Future Phase 3 durable replay must use stable identities, revisions, an explicit retention window and an authorized replay boundary. WebSocket ordering applies to a socket. Application validation and durable delivery have separate semantics.

### Financial wire and schema evolution

The schema lives in `protocol/gateway/v1.proto`. Prices and quantity steps are exact scaled signed 64-bit integers with the scales declared in the dictionary. Optional scalars preserve missing versus zero. Candle volume keeps signed high and unsigned low limbs of a 128-bit integer, with a separate completeness flag. UTC timestamps carry seconds and nanoseconds. Trading days are numbered from the proleptic Gregorian Common Era, with January 1 of year 1 as day 1. A trading date is separate from UTC and comes from the source or analytics session. A provider's time or a trading date cannot substitute for a UTC receive instant.

Only major version 1 is currently accepted. The command envelope announces its version before subscription. A new optional tag can be added without forcing upgrades where the default preserves meaning. Readers ignore unknown additive Protobuf fields. An unrecognized required record type or schema major requires fail-closed resync or explicit version rejection. Keep removed field numbers and names permanently reserved. Never change precision, units, identity or completeness semantics without a compatible representation or new major. Additional client capabilities must be negotiated before a server sends record kinds whose absence would break continuity. The v1 deployment exposes one codec with an independent transport frame interface.

The v1 timeframe codes 1 through 15 map to 1, 5, 15, 30, 60, 180, 300, 900, 1,800, 3,600, 7,200 and 14,400 seconds, then daily, weekly and monthly. Quote freshness codes 1 through 4 are empty, current, stale and recovery required. Candle quality bits 0–1 encode source time quality as exchange, provider or reception. Bits 2–4 carry complete, corrected and unresolved. A snapshot and its first subsequent sequence are scoped by the server instance, connection, catalog generation and subscription revision.

### Resource and security boundaries

Default limits include 1,000 active sessions, 200 selectors per subscription, 24 KiB inbound messages, 128 KiB outbound messages, 64 mailbox entries, 256 KiB referenced payload per client and 128 MiB of referenced payload summed across clients. A pending snapshot is counted against these byte budgets. Writes are deadline-bounded and each socket drains one bounded batch before yielding. A fixed-window admission cap and a semaphore bound accepted session work. Closed connections release postings and mailboxes. The process also bounds the projected route universe and client buffers. Object headers, native TLS buffers, kernel sockets and client memory are separate from the mailbox budget.

The runtime server is restricted to loopback and rejects browser origins. TLS keys come from explicit PEM files. Certificate and hostname verification are required on the reference client. An isolated bearer secret comes from the environment. The server compares its digest in constant time and checks authorization before subscription and again before delivery. When a grant expires or is revoked, queued market data is suppressed, and the socket receives a terminal control if writable. Bytes already handed to the kernel before revocation cannot be recalled. No credential, real customer identity, market token, or data redistribution right is bundled. A trusted host must establish session permissions separately from the capability to ingest a source.

Control and required events can drain immediately. A configurable fixed display-only batching window allows 0 to 20 ms. The adaptive default caps the ordinary wait at 1 ms and shortens it to 250 microseconds when a half batch is queued, subject to the runtime timer. The quote/candle aggregation path does not see this coalescing. Catalog invalidations, auth expiration, and orderly shutdown dispose of obsolete queues.

## Local commands

Create an isolated loopback certificate with a hostname SAN. The private key belongs in the ignored local output directory. Use a locally installed OpenSSL or the executable bundled in Git for Windows.

```powershell
cargo build --locked --release --bin parity-gateway
New-Item -ItemType Directory -Force target/phase-2d | Out-Null
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj /CN=localhost -addext subjectAltName=DNS:localhost -addext basicConstraints=critical,CA:FALSE -keyout target/phase-2d/loopback-key.pem -out target/phase-2d/loopback.pem
```

Set `PARITY_GATEWAY_SECRET` securely in both shells using the same high-entropy isolated value of at least 32 printable non-space characters. Run the server in one shell and the trust-pinned client in another.

```powershell
target/release/parity-gateway.exe serve --cert target/phase-2d/loopback.pem --key target/phase-2d/loopback-key.pem --rate 1000 --events 60000
target/release/parity-gateway.exe client --ca target/phase-2d/loopback.pem --slot 0 --chart --trades --seconds 8
target/release/parity-gateway.exe fixture target/phase-2d/interop
```

The server accepts a synthetic PAR2 file with `serve --replay <capture>` and its matching UTC `--origin <timestamp>` for chart session boundaries. For the existing `parity-market-data capture` command's synthetic 25 November 2026 trading date, set `--origin 2026-11-25T09:00:00Z`. The replay reception UTC advances from that origin using recorded pacing. Chart subscriptions are available for the first eight fixture slots. PAR2 remains a local synthetic format.

```powershell
$bench = @('benchmark','--cert','target/phase-2d/loopback.pem','--key','target/phase-2d/loopback-key.pem')
.\scripts\measure-gateway.ps1 -Name reference-100 -Workload ($bench + @('--clients','100','--rate','10000','--observations','16000','--adaptive'))
.\scripts\measure-gateway.ps1 -Name mixed-100000 -Workload ($bench + @('--clients','100','--rate','100000','--observations','100000','--mixed','--adaptive'))
.\scripts\measure-gateway.ps1 -Name bounded-endurance -Workload ($bench + @('--clients','100','--rate','10000','--observations','25000','--mixed','--adaptive','--rounds','20'))
cargo build --locked --release --features gateway-bench-allocations --bin parity-gateway
.\scripts\measure-gateway.ps1 -Name allocator -Workload ($bench + @('--clients','100','--rate','10000','--observations','16000','--adaptive'))
```

The versioned Java interoperability command uses protoc and the Java runtime JAR from the same Protobuf release. From the repository root with a JDK, set `$protobuf` to the runtime JAR path and run the following. The small deterministic Rust and Java fixtures are kept beside the schema.

```powershell
$java = 'target/phase-2d/java'
New-Item -ItemType Directory -Force $java | Out-Null
protoc --proto_path=protocol/gateway "--java_out=$java" protocol/gateway/v1.proto
$sources = @(Get-ChildItem $java -Filter '*.java' -Recurse | ForEach-Object FullName)
javac -cp $protobuf -d $java @sources protocol/gateway/Interop.java
java -cp "$protobuf;$java" Interop target/phase-2d/interop
target/release/parity-gateway.exe fixture target/phase-2d/interop --verify-java
```

## Measurements and verification

### Release tests on Windows

Windows 11 x86-64 on a Ryzen 7 8845HS with 8 cores and 16 logical processors. Rust 1.99.1, release mode. Both ends ran in one process over certificate-verified TLS on TCP loopback. The release workload enters at the normalized gateway publication boundary. The separate synthetic and PAR2 pilot tests run through the market-data and analytics adapters. The gateway run uses 1,024 routes with varied watchlists and 72% of quote observations on a single instrument common to all subscriptions unless otherwise stated. The mixed run adds a required synthetic trade every 128 inputs, independently verified at the consumer.

Every run has absolute producer deadlines, so late production stays visible in scheduled-to-verified age. Producer scheduling measures scheduled time to start of publication. Projection, lookup and enqueue measure in-process work. The socket records sampled mailbox residence, envelope encoding and write/flush separately. The receiving client records scheduled-to-read and application decode plus value checking. These use matchable timestamps for the verified quote samples. Mailbox and socket percentiles have different sample cohorts, so subtracting their p99 values does not yield a network percentile. Server counters include control traffic and frames that were written without proof of client application. Samples from clients that ended early can still count verified records. Completion requires the final fixture marker and every required trade when subscribed.

A process sampler captured CPU core-seconds, working set and private memory. Socket byte counters report encrypted TCP stream bytes, excluding IP and TCP headers. Reported allocations are measured separately with the instrumented release build. Kernel socket memory and production network overhead remain unmeasured.

### Window and TCP write policy

All rows offered 16,000 quote observations over 1.6 seconds to 100 clients with 10 selectors each. Nagle was disabled except in the named row. Windows timings include the same-process client and runtime scheduler.

| Window / policy | Complete | WSS frames | Verified rows | Display replaced | Encrypted egress MiB | CPU cores | Peak RSS MiB | Scheduled to verified ms (p50/p95/p99/p99.9/max) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 0 ms | 100/100 | 195,793 | 199,559 | 956,289 | 24.46 | 5.80 | 19.51 | 0.51 / 1.11 / 1.52 / 2.76 / 5.53 |
| 1 ms | 100/100 | 114,092 | 118,038 | 1,037,810 | 14.40 | 5.62 | 19.14 | 0.64 / 1.47 / 2.28 / 3.97 / 4.71 |
| 2 ms | 100/100 | 69,706 | 73,653 | 1,082,195 | 8.92 | 5.04 | 19.25 | 0.48 / 1.57 / 2.99 / 4.01 / 4.35 |
| 5 ms | 100/100 | 30,277 | 34,225 | 1,121,623 | 4.06 | 5.08 | 19.73 | 0.33 / 3.28 / 5.45 / 6.70 / 6.71 |
| 10 ms | 100/100 | 15,568 | 19,459 | 1,136,389 | 2.25 | 4.30 | 19.66 | 0.31 / 9.31 / 10.71 / — / 11.24 |
| 20 ms | 100/100 | 7,925 | 11,519 | 1,144,329 | 1.30 | 4.01 | 19.51 | 0.39 / 17.00 / 20.38 / — / 20.94 |
| Adaptive 1 ms | 100/100 | 109,632 | 113,580 | 1,042,268 | 13.83 | 4.91 | 19.21 | 0.65 / 1.54 / 2.35 / 3.66 / 8.49 |
| 1 ms, Nagle enabled | 100/100 | 114,977 | 118,925 | 1,036,923 | 14.49 | 5.06 | 19.66 | 0.61 / 1.49 / 2.30 / 3.35 / 5.02 |

At 1 ms, fixed batching reduced the wire volume versus immediate delivery and stayed within the five-millisecond clean-loopback p99 objective. The 5 ms and longer windows breached that deadline for this workload. Adaptive batching had similar freshness with fewer frames than immediate delivery. TCP_NODELAY remains the baseline from the evaluation. The one Nagle-enabled comparison showed similar tails and is insufficient to justify a general socket-tuning change.

### Rate, scale and overload

| Run | Admitted / complete / offered | Logical observations | Achieved observations/s | Logical fan-out | Verified rows / required | Reliable overflows | Egress MiB | Peak RSS MiB | Verified p99 ms |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| batch-adaptive | 100 / 100 / 100 | 16,000 | 10,000 | 1,155,848 | 113,580 / 0 | 0 | 13.83 | 19.21 | 2.35 |
| steady-50000 | 100 / 100 / 100 | 50,000 | 36,361 | 3,651,418 | 104,346 / 39,000 | 0 | 8.66 | 19.25 | 372.92 |
| steady-100000 | 100 / 100 / 100 | 100,000 | 35,757 | 7,302,737 | 198,771 / 78,100 | 0 | 15.94 | 20.57 | 1,781.37 |
| sparse-100000 | 100 / 100 / 100 | 100,000 | 99,996 | 88,072 | 62,477 / 0 | 0 | 6.47 | 19.52 | 2.47 |
| burst-500000 | 100 / 100 / 100 | 125,000 | 36,540 | 9,127,299 | 243,104 / 97,600 | 0 | 19.21 | 20.70 | 3,142.50 |
| scale-1000 | 1,000 / 1,000 / 1,000 | 5,000 | 4,093 | 3,675,673 | 51,478 / 0 | 0 | 7.75 | 118.15 | 1,252.96 |
| scale-5000 | 5,000 / 878 / 5,000 | 2,000 | 455 | 7,738,890 | 78,467 / 0 | 4,118 | 100.84 | 1,040.89 | 12,740.33 |
| scale-10000 | 10,000 / 10,000 / 10,000 | 1,000 | 306 | 7,234,637 | 42,947 / 0 | 0 | 22.59 | 506.39 | 3,715.89 |
| slow-bounded | 100 / 99 / 100 | 12,000 | 10,001 | 877,444 | 99,637 / 9,223 | 0 | 11.48 | 20.05 | 2.02 |
| stalled | 100 / 99 / 100 | 12,000 | 10,000 | 877,444 | 101,842 / 9,207 | 0 | 11.77 | 19.63 | 1.86 |

The 50K, 100K and 500K figures describe the offered schedule for the hot-key workload. Effective producer capacity was about 36K observations/s and scheduled delay accumulated. The nominal 250 ms burst therefore took about 3.4 s to route. All 100 clients eventually completed the 100K and burst workloads and verified the full required trade count. Replaceable quotes were coalesced. The earlier Phase 2D-R 64-frame global ring was removed. Per-client queue saturation remained visible at 5,000 clients. A 10,000-client admission trial completed with a much shorter workload and second-scale tails, which does not establish a useful steady-state limit.

The 100-client, 10K/s runs with 10 selectors are the demonstrated desktop operating envelope for the skew-tested gateway input. The high-rate scheduling and tail objectives were missed under hot fan-out. Observed stress concentrated in serialized per-posting mailbox work and the producer schedule, while sampled codec and individual write stages were much shorter. The harness shares cores with the clients. These measurements cannot isolate the scheduler penalty of Windows or establish server-only capacity. Production capacity requires an independent Linux run.

The sparse quote-only case spread its 100,000 inputs over the non-hot instruments. With about 88,000 logical recipient records it achieved 99,996 inputs/s and 2.47 ms scheduled-to-verified p99 with all 100 sessions complete. The mixed hot run produced over 7.3 million logical recipient records from the same offered observation count. The comparison shows the operating envelope is sensitive to recipient multiplicity and queuing, even at a fixed input rate.

Peak working set divided by offered clients was about 197 KiB per client/server pair in the 100-client adaptive test, 121 KiB at 1,000, 213 KiB at 5,000 with 199 selectors, and 52 KiB at 10,000 with ten selectors. These ratios include process overhead and reflect different workloads and completion rates. They exclude kernel socket memory.

### Timing breakdown

| Stage | 100 clients, adaptive 10K p50/p95/p99/p99.9/max (µs) | 100 clients, mixed offered 100K p50/p95/p99/p99.9/max (µs) |
| --- | --- | --- |
| Route lookup, idle index | 0.10 / 0.20 / 0.20 / 0.30 / 3.70 | 0.10 / 0.20 / 0.20 / 0.30 / 15.90 |
| Producer schedule delay | 0.20 / 12.20 / 122.90 / 346.20 / 381.30 | 889,396.00 / 1,705,380.50 / 1,778,948.00 / 1,794,212.60 / 1,796,603.30 |
| Projection, route and enqueue | 33.30 / 81.40 / 178.70 / 499.70 / 1,016.70 | 21.80 / 84.00 / 258.90 / 410.60 / 550.70 |
| Mailbox dwell | 1,218.10 / 2,484.30 / 3,860.00 / 6,392.40 / 7,833.80 | 2,032.40 / 7,183.80 / 10,797.60 / 15,703.70 / 16,869.30 |
| Protobuf envelope encode | 0.70 / 1.50 / 2.60 / 5.40 / 16.80 | 0.80 / 2.00 / 3.20 / 10.10 / 49.20 |
| TLS write and flush | 20.80 / 39.80 / 55.30 / 153.10 / 511.50 | 23.10 / 45.00 / 63.20 / 160.60 / 350.00 |
| Input receipt to mailbox discharge | 95.50 / 293.10 / 1,755.30 / 2,652.90 / 3,377.80 | 745.50 / 5,809.30 / 9,540.10 / 13,528.70 / 15,705.10 |
| Scheduled to client read | 646.30 / 1,534.30 / 2,345.80 / 3,654.60 / 8,485.40 | 903,327.90 / 1,703,012.10 / 1,781,364.30 / 1,796,510.30 / 1,800,577.70 |
| Client decode and verification | 3.80 / 8.20 / 11.50 / 32.90 / 183.30 | 5.20 / 12.00 / 16.80 / 51.30 / 387.60 |
| Scheduled through verification | 650.00 / 1,539.90 / 2,350.70 / 3,663.40 / 8,490.30 | 903,334.70 / 1,703,020.30 / 1,781,371.90 / 1,796,515.50 / 1,800,589.70 |
| TLS admission through snapshot | 33,755.30 / 38,181.20 / 38,820.40 / — / 38,958.30 | 18,428.60 / 20,399.00 / 21,817.00 / — / 22,785.20 |

The separate allocator-count build recorded 2,543,799 successful allocation calls and 7,376 reallocations at 1,556,588 requests/s across both endpoints for its measured run. Requested bytes were 136.78 MiB. Atomics change runtime cost, so these timings are separate from the primary table.

### Bounded endurance and slow clients

The endurance run completed 2,000/2,000 sessions across 20 reconnect rounds. It processed 500,000 logical observations and verified 390,000 required trades and 4,278,664 total client records. Wall time was 51.70 s. Peak working set was 22.55 MiB and sampled peak private memory was 16.66 MiB. Average CPU use was 6.33 logical cores. Total encrypted egress was 488.04 MiB. All rounds released session memberships and retained mailbox bytes. This bounds the tested run and does not establish full-session memory stability.

The stopped-reader run completed 99/100 and verified continuity for the other 99. Short synthetic WSS traffic can fit the unconsumed client socket buffers. The in-process saturation test separately forces required mailbox overflow and validates explicit resync. The first slow-reader benchmark exceeded its harness drain deadline because the test client kept consuming buffered frames at 25 ms per frame. The initial failure log was kept. The follow-up limits the slow reader to a bounded observation window while preserving actual delivery and required counts for other readers.

Diagnostic logs are under `target/phase-2d/`. The benchmark supervisor retains attempts with distinct filenames. An exit status of zero means the harness recorded the run. Its completion and failure fields describe the outcome for individual clients. The raw JSON also records display drops, subscription invalidations, high-water marks, client verification counts, and separate p99.9 and maxima when samples support them.

### Regression and dependency verification

Cargo formatting, Clippy across all targets and features with warnings denied, default debug and release builds, and the instrumented release gateway build passed. The root report counts 47 existing tests and 10 gateway tests. The separate Phase 2D-R crate passed eight tests. The PostgreSQL launcher ran all 167 labels and shut down the fresh isolated cluster. SHA-256 matched every recorded migration and original source artifact. The report and run logs are in `target/phase-2d/`.

The separate offline CLI verification ran the selected WSS path with the real market-data and analytics engines. The clean synthetic pilot applied 6,487 observations out of 6,500 source messages, with the other messages used for feed control. Its client reconstructed quote, depth and six candles. The faulted PAR2 capture offered 6,500 messages, applied 5,699 observations, rejected 786 during injected source faults and recovered one upstream connection. Its client applied 5,135 gateway records, observed 29 scoped gap or stale status records, and ended with a quote, a depth image and five candles. Multiple field controls can describe the same source fault. These counts do not measure historical recovery. Both final client/server pairs exited cleanly and released their memberships.

The first faulted replay produced repeat gap controls as individual instruments waited for a new base. The corrected adapter reports the detected sequence gap and keeps affected state stale until an instrument gets its own recovery image. The WSS reference client also waits for a bounded peer close before dropping TLS. The earlier traces remain in `pilot-replay*` and the verified traces use `verified-*`.

The active gateway uses the already selected tokio-tungstenite 0.30.0 with rustls 0.23.46, tokio-rustls 0.26.6 and prost 0.14.6. TLS checks covered untrusted certificates and failed credentials. The root lockfile audit and its pre-Phase-2D baseline both showed the same three advisories and one maintenance warning. The Windows production dependency graph includes the affected `url` version through SQLx. RSA and SQLite appeared in the lockfile audit and were absent from the Windows normal dependency graph. Those inherited dependency findings remain open. The gateway remains restricted to its synthetic listener. [RustSec audit tool](https://github.com/rustsec/rustsec/blob/main/cargo-audit/README.md)

## Deployment and Phase 2E gates

An instance owns its local WSS sockets, session identifiers, mailboxes and sequencing. A gateway group must know which catalog generation and effective projection each source lane is serving, including same-version scheduled changes. A future load balancer needs verified TLS, suitable WebSocket idle and drain timeouts, and routing that keeps each established connection on its owning instance. A reconnect can land at another instance and starts a new snapshot. Socket-local acknowledgements cannot establish a cross-process replay cursor. A future authorized input boundary can provide independently budgeted, versioned event delivery where a single process is insufficient.

Readiness requires a usable catalog, healthy downstream ingest and no drain. The health interface exposes aggregate counters without provider secrets. Shutdown stops admission, invalidates subscriptions and drains to a bounded deadline. A production deployment would need a secured health endpoint, listener policy, customer authentication, encrypted material rotation, redistribution review and load-balancer checks.

Representative Linux server latency, kernel socket buffers, impairment, and multi-hour or full-session memory stability remain Phase 2E verification. Physical Android testing remains open for certificate handling, foreground/background transitions, Wi-Fi and cellular changes, and battery and thermal behavior. Earlier source blockers remain open for Kite authorization, BSE and NCDEX files and crosswalks, NSE currency/commodity/rates master verification, MCX member-master dependencies, and the 504-second derivative full-snapshot reconciliation. [Catalog operating limits](PHASE_1G.md#operating-limits-and-phase-2-readiness) [Native pilot](PHASE_2B.md#authorized-live-pilot)

For an initial Linux baseline, build the default release with the same synthetic TLS identity and isolate the experiment on a host with sufficient file descriptors and ephemeral ports. For 50,000 or 100,000 clients across a fleet, repeat with five or ten instances of the 10,000-client synthetic check. Each invocation uses its own loopback listener, and placements should be recorded. A separate client-host harness and synchronized measurement are required for server-only capacity conclusions.

```bash
cargo build --locked --release --bin parity-gateway
ulimit -n 65536
/usr/bin/time -v target/release/parity-gateway benchmark \
  --cert target/phase-2d/loopback.pem --key target/phase-2d/loopback-key.pem \
  --clients 1000 --subscriptions 50 --rate 10000 --observations 10000 \
  --mixed --adaptive > target/phase-2d/linux-1000.jsonl
# In a separate terminal, inspect the test process and sockets while it runs.
ss -tinm
```
