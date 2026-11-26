# Phase 2B — Kite Connect market data

Parity implements the public Kite Connect V3 quote protocol. Offline integration uses synthetic fixtures and a loopback WebSocket. An authorized native connection remains a separate verification step.

## Completion checklist

- [x] Re-read the phase brief and inspect the working tree, interrupted logs and active processes.
- [x] Verify the SHA-256 baseline for all 14 migrations and 50 local source files.
- [x] Verify the short endurance smoke run and its socket cleanup.
- [x] Verify the full 30-minute endurance run.
- [x] Verify all protocol, recovery, transport and regression tests.
- [x] Record formatting, Clippy, debug and release checks.
- [x] Record all 167 labeled isolated PostgreSQL checks.
- [x] Record release protocol and loopback timings and check the Phase 2A baseline workload.
- [x] Verify the live command's offline denial path and complete the operator runbook.
- [x] Reconcile the report with the logs and finish at the Phase 2B boundary.

## Checkpoint after the interruption

The first recorded endurance attempt ended in a client receive timeout. That version created a new listener for every round. A subsequent build reused one listener and improved failure diagnostics. The last fixture patch also disabled Nagle buffering on the accepted loopback socket, checked the exact subscription and unsubscription messages, and restored the original two-second socket timeout. The previous launch recorded 60 completed rounds and 45,000 applied images before its log stopped. On resumption, the recorded worker was gone and the run had neither a terminal test result nor a final memory report. Its exact termination cause is unavailable. The earlier timeout alone cannot establish why the later worker disappeared.

The earlier interruption left two all-zero files, the in-progress pilot source and the existing database launcher. Their contents were recovered from the inspected implementation and command history. The database launch retained the established isolated databases and test targets. Historical migration and source files were unchanged.

The recovered 25-second fixture passed at the original two-second timeout. It completed 25 rounds and applied 18,750 images. Each round verified the commands, replaced the catalog once, checked old-generation reclamation, saturated the bounded eight-event sink, then closed the client and joined the mock and reader tasks. It recorded 18,550 intentional downstream losses and all 18,750 current-state applications. The test worker reported success. The original PowerShell wrapper had lost its child exit status, so the monitor now retains a native process handle and flushes memory observations as it goes. Both subsequent release benchmarks returned exit status zero through the updated wrapper.

The separate full run completed with exit code zero, no stderr and a terminal test record. The output, persistent memory samples and terminal report are `target/phase-2b/EnduranceFull.log`, `EnduranceFull-memory.csv` and `EnduranceFull-process.json`.

## Adapter architecture

| Component | Responsibility |
| --- | --- |
| `kite::protocol` | Borrowed packet views, exact framing, mode and segment validation, heartbeat and text categories |
| `kite::transport` | Tokio WebSocket with Rustls/WebPKI for the fixed native hostname, control frames, bounded reads and writes, redacted failures |
| `kite::session` | Scoped canonical bindings, integer normalization, desired modes, connection tokens, first-image confirmation, freshness and diagnostics |
| `kite::pilot` and `parity-kite` | Explicit live opt-in, approved manifest and database grant, bounded retries, aggregate timing and cancellation |
| Phase 2A engine | Atomic provider-neutral quote images, current quote and depth snapshots, stale state and independently bounded consumers |

One writer receives and applies each complete WebSocket message inline. Transport message allocations are bounded. There is no additional ingress queue. The decoder borrows the message, and normalization uses bounded stack storage for five levels per side. The core retains one current image per subscription, reuses book capacity after allocation, and separates observation freshness from immutable catalog ownership. PostgreSQL checks are on the control path, outside packet normalization and application. A slow control-plane check can still delay socket reads in this small pilot. Measure that pause on the pilot host before expanding this architecture.

## Protocol and financial semantics

| Layout | Bytes | Fields |
| --- | ---: | --- |
| LTP | 8 | Token and last price |
| Index quote / full | 28 / 32 | Last, session high, low, open and close, price-change field, and an exchange timestamp in full mode |
| Listed quote / full | 44 / 184 | Last price, last traded quantity, average traded price, cumulative volume, aggregate buy and sell quantity, OHLC, plus last-trade and exchange timestamps, open interest and five levels on each side in full mode |

Kite messages use big-endian packet counts, lengths and fixed-width fields. The decoder scans lengths and rejects truncation, trailing bytes, unsupported sizes and excessive counts before admitting packets. The recognized one-byte binary heartbeat carries no quote. The implementation bounds a binary message to 3,000 packets and 558,002 bytes. Text has a 16 KiB processing bound within the transport message limit. The adapter classifies errors, notices and order postbacks. It discards text payloads and does not apply order postbacks.

Wire prices use two decimal places by default, seven for NSE currency derivatives, and four for BSE currency derivatives and the NCO segment. The public protocol explains the common divisor and NSE currency exception. The official Python and Java clients establish the BCD and NCO distinction. Phase 2B preserves signed wire prices, numeric token identity and exact rescaling. The adapter checks the configured segment against token bits. Depth prices and quantities follow the verified listing grid. Last size, cumulative volume, open interest and totals use exact quantities without executable lot-grid checks. Average price retains its source scale and may fall between ticks. Session statistics are observed prices and remain exact when off the executable grid. Missing fields stay absent. Zero timestamps remain absent. Price-change and aggregate depth order counts are not used to infer trades or individual orders. [Kite WebSocket protocol](https://kite.trade/docs/connect/v3/websocket/) · [Official Python client](https://github.com/zerodha/pykiteconnect/blob/master/kiteconnect/ticker.py) · [Official Java client](https://github.com/zerodha/javakiteconnect/blob/master/kiteconnect/src/com/zerodhatech/ticker/KiteTicker.java)

The manifest supplies an approved trading date and UTC session window per route. Full images preserve the separate last-trade timestamp and exchange observation timestamp when present. Provider event time stays absent because the wire layout lacks it. Within a session, older exchange-timestamped images are rejected even after an untimed image. Untimed packets follow monotonic local reception. Duplicate images can arrive and are safe current-state replacements. Cumulative volume cannot regress in a continuous session. Exchange timestamp differences are clock observations and require synchronized clocks and known timestamp semantics before interpreting them as transport latency.

## Subscription and recovery semantics

Kite documents up to 3,000 instruments per socket and three sockets per API key. The pilot uses one socket and 10–25 instruments. It sends the documented subscribe and mode commands. The first valid image in the requested mode moves an instrument from pending to active. Old or mismatched modes are counted without applying them. Unsubscribe retires a dispatch token for that socket. Changing back to a previously seen mode requires a new connection, because late packets from that mode carry no subscription revision. Venue, segment, namespace, provider capability, listing lifecycle, effective assignment and expected canonical IDs are checked before subscription. Token reuse requires a fresh catalog resolution. Published identity changes retire the old lane and a reconnect rebinds the approved manifest. [Kite streaming limits and commands](https://kite.trade/docs/connect/v3/websocket/) · [Kite instrument master and token reuse](https://kite.trade/docs/connect/v3/market-quotes/)

Kite publishes no exchange sequence, subscription acknowledgment or gap replay in this protocol. A fixed five-level image reestablishes the visible book for its subscription. It gives no evidence of what arrived during the outage. A failed frame or lost socket makes the lane stale. A new connection starts empty and rejects the old connection generation. The default quote freshness is five seconds and heartbeat silence cutoff is ten seconds. The pilot reconnects on transient failures with capped jitter and at most four total attempts. Authentication, permission, rate limiting and protocol failures stop the run. A malformed or unavailable image does not activate depth. Shutdown closes the socket and invalidates the lane.

## Running offline verification

```powershell
cargo fmt --all -- --check
cargo clippy --locked --offline --all-targets -- -D warnings
cargo build --locked --offline
cargo build --locked --offline --release
cargo test --locked --offline
powershell -NoProfile -File scripts/test-db.ps1 -Offline
powershell -NoProfile -File scripts/measure-kite.ps1 -Workload Protocol
powershell -NoProfile -File scripts/measure-kite.ps1 -Workload Loopback
powershell -NoProfile -File scripts/measure-kite.ps1 -Workload Endurance -EnduranceSeconds 25 -RunLabel EnduranceSmoke
powershell -NoProfile -File scripts/measure-kite.ps1 -Workload Endurance -EnduranceSeconds 1800
```

Wait for the endurance test's `KITE_ENDURANCE` result and successful exit code. The periodic `KITE_ENDURANCE_PROGRESS` lines are checkpoints only. The script saves stdout, stderr, a continuously flushed memory CSV and a terminal process report under `target/phase-2b`.

## Release benchmarks

Windows 11 x64, AMD Ryzen 7 8845HS, 15.3 GiB RAM, Rust 1.99.1. All inputs were generated protocol fixtures. Protocol cases used 60,000 frames each, either one packet or 24 repeated packets per frame. The raw decode probe checks frame structure and reads the segment, token and mode. Throughput also includes a second framing pass, checked normalization and application. Quotes cycle through LTP, listed quote, CDS full depth and MCX full depth. These tests do not exercise the broker's live rates.

Each latency cell is P50 / P95 / P99 / observed maximum in microseconds. The decoder timing samples 8,572 frames for each row. The normalization and application samples cover 8,572 single packets or 100,000 observations in the batch rows. Application is measured from frame reception, so later packets in a batch include earlier packet processing.

| Mode | Packets per frame | Images/s | Decode frame (µs) | Normalize image (µs) | Reception to apply (µs) |
| --- | ---: | ---: | --- | --- | --- |
| LTP | 1 | 2,359,270 | 0.0 / 0.1 / 0.1 / 0.6 | 0.0 / 0.1 / 0.1 / 11.3 | 0.3 / 0.4 / 0.6 / 387.6 |
| LTP | 24 | 3,507,264 | 0.2 / 0.3 / 0.4 / 14.0 | 0.0 / 0.1 / 0.2 / 125.2 | 3.5 / 7.1 / 10.7 / 424.9 |
| Listed quote | 1 | 1,700,189 | 0.0 / 0.1 / 0.1 / 0.4 | 0.1 / 0.2 / 0.2 / 373.1 | 0.4 / 0.6 / 0.7 / 657.5 |
| Listed quote | 24 | 3,049,451 | 0.2 / 0.3 / 0.4 / 5.1 | 0.1 / 0.2 / 0.3 / 172.5 | 4.0 / 8.7 / 14.9 / 484.3 |
| CDS full | 1 | 1,476,149 | 0.0 / 0.1 / 0.1 / 19.0 | 0.2 / 0.4 / 0.4 / 13.4 | 0.5 / 0.8 / 1.0 / 22.2 |
| CDS full | 24 | 1,739,301 | 0.2 / 0.3 / 0.5 / 1.9 | 0.2 / 0.4 / 0.6 / 116.4 | 6.7 / 15.2 / 23.6 / 481.4 |
| MCX full | 1 | 1,460,060 | 0.0 / 0.1 / 0.1 / 7.1 | 0.2 / 0.4 / 0.5 / 6.0 | 0.5 / 0.8 / 1.1 / 88.6 |
| MCX full | 24 | 1,856,230 | 0.2 / 0.3 / 0.5 / 15.2 | 0.2 / 0.4 / 0.6 / 106.0 | 6.3 / 13.1 / 22.3 / 448.0 |

The scoped binding probe used 25,000 lookups of one token against the small projection and measured 0.9 / 1.4 / 2.2 / 131.9 µs. The protocol process peaked at 9.72 MiB with 2.58 seconds of sampled CPU time over 2.79 seconds of wall time. Binary decode borrows bytes. Fixed-depth state reuses vectors once their capacity is established, while WebSocket message ownership and read copies still have costs. Allocation count and rate were not instrumented.

The loopback producer and writer ran on separate OS threads. Each trial offered 12,000 frames at 10,000 frames/s and applied every scheduled observation. The offered schedule retains original frame due times even when a producer wakes late. Batches used 25% LTP, 25% quote and 50% full depth. Payload totals were 1,308,000 and 30,840,000 bytes for the two trials. The process peaked at 8.22 MiB, with 2.69 sampled CPU seconds and 2.54 elapsed seconds.

| Packets/frame | Images/s | Scheduling delay (µs) | Dispatch to receipt (µs) | Receipt to apply (µs) | Scheduled to last apply (µs) |
| ---: | ---: | --- | --- | --- | --- |
| 1 | 10,000 | 245.3 / 400.6 / 13,884.7 / 23,714.3 | 16.6 / 77.1 / 135.5 / 623.1 | 0.9 / 4.0 / 6.8 / 299.0 | 268.7 / 506.7 / 13,897.7 / 23,743.7 |
| 24 | 239,988 | 241.7 / 400.3 / 466.9 / 1,447.5 | 36.4 / 84.7 / 140.6 / 398.0 | 6.7 / 15.5 / 23.7 / 118.7 | 297.3 / 497.3 / 583.1 / 1,601.5 |

Each row samples 1,715 frames. Receipt-to-apply covers 1,715 and 41,160 observations respectively. A desktop scheduling delay drove the single-packet tail. Loopback excludes broker and exchange network time, TLS overhead and catch-up after a real network outage.

The Phase 2A core regression used the same 250,000-subscription, 20-second, 100,000-frame/s shape. It applied 1,999,960 observations at 99,996/s. Simple application matched the previous 1.7 µs P99. This run measured 643.0 µs P99 from reception and 839.7 µs P99 from scheduled time, with zero queue rejects or discards. The quote-reader P99 was 1.8 µs and the ingress peaked at 2,920 frames. Treat scheduling tails and queue pressure as host-dependent.

The independent 250,000-instrument replacement workload rebuilt the catalog in 3.01 seconds while applying 11,582,424 last-price updates. Its atomic swap took 0.9 µs. Direct application was 0.2 / 0.5 / 0.7 / 32.5 µs over 45,244 samples. The catalog payload estimate was 262.8 MiB per generation. Market-state storage was estimated at 183.9 MiB, compared with 179.9 MiB in Phase 2A at this size. Extended quote metadata accounts for 16 additional inline bytes per allocated slot, with observation details allocated on demand. The previous generation was reclaimed after the explicit reader released it.

### 30-minute endurance and resource cleanup

The loopback run lasted **1,800.16 seconds**. It completed **1,763 connection rounds** and applied all **1,322,250 synthetic images**. Each round used a persistent loopback listener, a new socket and lane, a three-subscription mixed-mode batch, one catalog replacement, a slow eight-item sink, an unsubscribe and explicit shutdown. Each catalog generation was released after its last pin. The test joined each mock provider and concurrent reader. It counted 320,039 quote reads and 1,308,146 intentional slow-sink losses. The sink stopped accepting events after saturation, while the writer continued applying every offered image. The full run exercised orderly reconnect and close. Abrupt socket reset, error redaction and stale-state transitions were verified separately by tests.

| Measurement | Samples | P50 / P95 / P99 / max (µs) |
| --- | ---: | --- |
| WebSocket reception to application | 84,624 | 2.7 / 16.5 / 24.7 / 5,527.8 |
| Concurrent quote read | 100,046 | 1.5 / 3.2 / 6.0 / 9,851.2 |
| Round start through first valid image | 1,763 | 15,887.1 / 25,719.3 / 32,239.5 / 52,114.8 |

The first-image measure includes local setup, binding, the WebSocket upgrade and subscription, and begins after the prior round's backoff. It excludes exchange and broker network time. Process peak working set was **9.92 MiB**, with 46.89 seconds of sampled CPU time. The monitor recorded 1,768 memory samples. Median working set moved from 9.33 MiB in the first five minutes to 4.59 MiB in the final five minutes. Final-window samples ranged from 4.55 to 4.69 MiB and 106 to 108 handles. The tested workload showed no sustained working-set or handle growth. The operating system can trim working sets, and this measurement does not track allocator-private bytes or establish a memory bound for larger catalogs. The run used the restored two-second fixture timeout. No timeout recurred during the full run.

## Verification

- Formatting, Clippy with warnings denied, and debug and release executable builds passed.
- All 37 standard Rust tests passed, including eight Kite tests. The socket-reset test verifies timeout, reconnectable transport classification and stale quote and depth behavior. Another test verifies the pilot rejects remote PostgreSQL configuration without certificate and hostname verification. The default test directory held a corrupt Windows linker database and object file after the interruption. A fresh `CARGO_TARGET_DIR` rebuilt and ran the suite successfully.
- The isolated PostgreSQL 18.6 suite passed all 167 checks. The sorted check labels matched the Phase 2A log exactly. It used seven fresh loopback databases and stopped its test cluster.
- The recovered launcher also passed the opt-in investment and 10,000-contract reference dump-and-restore paths. Both restored catalogs matched the selected data and version fingerprints. Other historical opt-in ingestion and profiling workloads were outside Phase 2B verification.
- SHA-256 matched all 14 migration files and all 50 original source artifacts against the Phase 2A inventory. The phase adds no migration.
- The built live command returned `Permission` with opt-in absent and again with opt-in present and an expired, denied manifest. Neither preflight touched the broker or PostgreSQL.

## Authorized live pilot

**Status: blocked on provider access, current verified instrument mappings and approved data use.** No native WebSocket was opened. The command is for a provider-authorized, eligible account operator. Kite's terms require the operator to be of legal age to accept the contract or to have authority to act for the contracting entity. [Kite terms](https://kite.trade/terms/)

An eligible operator needs an active Zerodha account with TOTP, a developer account, a registered application and its redirect URL, and the Kite Connect plan with live market-data permission for the included exchanges and segments. The free Personal plan excludes live streaming. The pilot accepts an app API key and a current access token. The app operator obtains that token via the documented interactive Kite login and authorized backend exchange. The backend exchanges the short-lived request token with the SHA-256 checksum of the API key, request token and API secret, in that order. Keep the app secret, account password and TOTP outside Parity. Kite documents routine token expiry at 06:00 on the following day and earlier invalidation on logout. A fresh approved session is required when credentials expire. [Kite prerequisites](https://kite.trade/docs/connect/v3/) · [Official plan requirements](https://support.zerodha.com/category/trading-and-markets/general-kite/kite-api/articles/kite-connect-api-faqs) · [Kite login and token exchange](https://kite.trade/docs/connect/v3/user/)

Use a dedicated approved catalog connection. The operator supplies `PARITY_KITE_CATALOG_URL`, `PARITY_KITE_API_KEY` and `PARITY_KITE_ACCESS_TOKEN` through a secret launcher or protected process environment. The catalog login needs the normal runtime projection and `ops.catalog_version()` read privileges plus read access to the authorized rows in `source.dataset` and `source.dataset_permission`. Give it read privileges only. The command starts the connection read-only and requires `sslmode=verify-full` outside a local socket or a literal loopback IP. The registered provider and dataset UUIDs must match a current `source.dataset_permission` record with `use_code=stream`, `scope_code=internal`, `decision=allow` and the matching `terms_ref`. Its effective range must cover the manifest expiry. The pilot checks the grant before dialing and during the session. The manifest is an operator attestation and a binding to the approved grant, with provider and exchange source terms remaining authoritative.

Keep the manifest outside source control. It is version 1 and contains no credentials. The table lists all required fields. The application rejects unknown fields.

| Field | Value |
| --- | --- |
| `version`, `provider`, `dataset` | `1`, registered Kite provider UUID, approved stream dataset UUID |
| `authorization` | Object with `approval_reference`, `approved_for_internal_ephemeral_market_data` set to true after approval, and UTC `expires_at` |
| `connect_timeout_seconds` | Optional integer 2–30, default 12 |
| `routes[]` | `namespace`, `capability`, `venue`, `segment`, `wire_segment`, and `window` containing `date`, UTC `opens` and UTC `closes` |
| `instruments[]` | 10–25 entries with `token`, `mode` of `ltp`, `quote` or `full`, zero-based `route`, expected `instrument` UUID, expected `listing` UUID or null, and optional `series` and `reference_price_scale` |

Use exact, authorized instrument-master tokens for the pilot session. For listed instruments, match venue, segment, exchange symbol and series, canonical issue/listing and operative precision. For derivatives, also verify the underlying, expiry, right and strike as applicable. Select `nse`, `nfo`, `cds`, `bse`, `bfo`, `bcd`, `mcx` or `nco` only with verified mappings and rights. For an index, use `index`, a global instrument namespace, null venue, segment and listing, a verified benchmark UUID and explicit reference price scale. The prior BSE operational gate remains in force. Confirm that the chosen venue-local trading date and UTC windows reflect the approved timetable.

Once authorized, the eligible operator can launch the executable with opt-in for that process. This example assumes the secret launcher has already provisioned the three variables.

```powershell
$env:PARITY_KITE_LIVE = '1'
try {
    .\target\release\parity-kite.exe live-pilot --approval-manifest C:\protected\parity-kite-pilot.json --seconds 60
} finally {
    Remove-Item Env:PARITY_KITE_LIVE -ErrorAction SilentlyContinue
}
```

Diagnostics show authentication category, socket generation, catalog version, frame and applied counts, pending and stale subscriptions, aggregate sizes and timing. Market data stays in memory. Commercial internal use, storage, customer display and redistribution require rights explicitly covering the purpose, venue, segment, audience and retention. A personal Kite entitlement does not authorize public display or a commercial redistribution service. Negotiate the relevant exchange or authorized vendor agreement before building those paths. [Kite terms](https://kite.trade/terms/) · [NSE real-time data](https://www.nseindia.com/static/market-data/real-time-data-subscription) · [NSE data policy](https://www.nseindia.com/static/market-data/nse-data-policy)

The 504-second derivative reconciliation risk remains open. Approved source samples and verified identity crosswalks also remain open for BSE and NCDEX, NSE currency, commodity and rates contract masters and the MCX member master. The pilot still needs native evidence on packet variants, actual rates, source clock behavior, reconnect timing, freshness and entitlement handling. Phase 2C remains gated on successful authorized live observations and agreed operating and data-use budgets. [Phase 2A entry conditions](PHASE_2A.md#phase-2b-entry-conditions)
