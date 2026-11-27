# Phase 5 Assignment 3 continuation

The reviewed renderer checkpoint is `09193f0452d7a6a9d85b7ab50726063b17b9be49`. Assignment 2 remains at `f013213`. Neither checkpoint was pushed during this assignment.

| Milestone | Checkpoint |
| --- | --- |
| Recover Phase 5 and Assignment 3 scope | Complete. Existing Compose Canvas and backend execution reducers remain the selected paths. |
| Reduce 100K live chart allocations | Shared immutable historical prefix with an incremental primitive tail. Samsung traced release repeat completed all 500 updates. The first 100K run negotiated 30 Hz and yielded no frame metrics. Preserve both runs. |
| Separate visual publication from market data handling | Main-thread Choreographer callback scheduled only when display state is pending. Compose fling integrates elapsed frame time. |
| Add isolated execution gateway | Versioned fixture route, separate synthetic broker database, account-scoped projections and subscriber claims. First release fixture reached ready with historical data and execution enabled. |
| Native end-to-end integration | Order ticket, order management, account presentation and chart markers implemented in the working tree. Rust and Android builds, JVM oracles, isolated wire lifecycle and physical release trading checks passed. |

Raw artifacts and ongoing logs are under `target/phase-5-assignment-3/`. The wire, physical recovery, watchlist, and corrected physical instrumentation milestones are verified below. Owner review is the stopping boundary. No production or Phase 6 or 7 work is authorized.

## Integrated scope

The Android app uses the existing Catalog, Rust market state, TimescaleDB candle pages and v1 Protobuf market WebSocket. The opt-in loopback `/mobile/v1/execution` fixture adds bounded, versioned JSON with pinned TLS and a request UUID. Each operation is scoped to one of two independent disposable accounts through a short-lived opaque fixture lease. Database account grants and the existing execution worker make authorization, mapping, admission, financial validation and state decisions. The external counterparty ledger is in a different database from command and execution evidence. The fixture uses a deterministic reference price so a non-crossing working limit stays amendable while the same order can fill once amended across that price.

The Android ticket selects only instructions advertised for the authoritative execution listing. It uses `BigDecimal` and coefficient strings for exact quantities, ticks, limits, triggers, fills and balance values. The command key and payload are persisted before transmission. Command recovery checks the original receipt and only retransmits with the original key. Ticket publication and specification must match for a new order. Version checks and guarded exits still run in the backend. The client distinguishes local acceptance, dispatch, venue or broker results and uncertainty. Orders and charts share one foreground trading session. An ordered subscriber cursor advances only after the app persists that event's identity and sequence. Recovery reads exact missing events from the durable execution outbox. The chart draws execution markers separately from the cached base render node. Orders use the existing confirmed action dialogs for mutations.

Account values are observed data from the synthetic broker and retain the source timestamp, account and currency. Margin requirement may be unavailable. Price and quantity projections are typed separately from chart coordinates and local UI estimates. Unsupported listing bindings are refused. Fixture limits include two account slots, one active lease per slot, four visible order pages, 32 recent commands, 24 events per history page and a single in-flight client mutation. These are synthetic limits. They do not qualify real session leases, real execution rights, or order retention policies.

## Samsung chart performance

Tests used a Samsung SM-S921B (Android 17, API 37, arm64, Samsung s5e9945, Xclipse 940, 1080 × 2340 at 480 dpi). The case used candles, volume, SMA, EMA, panning/zooming, moving crosshair, a 128-bar page insertion and 500 updates across five seconds. All three comparable runs processed 500 updates, ended with the same final close and retained 100,128 candles. The bench reports app completion and Android frame deadlines. Perfetto supplies independent SurfaceFlinger display-frame joins.

| 100K / 100 updates per s | App frame P50 / P95 / P99 (ms) | Android app deadline misses | ART allocation | GC | Update-dispatch P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original release, untraced, 120 Hz | 11.770 / 16.451 / 21.068 | 6 / 595 | 1,633,251,328 bytes (1.52 GiB) | 31 / 955 ms | 10.197 ms |
| Assignment 3 release, untraced, 120 Hz | 7.642 / 11.391 / 13.787 | 2 / 599 | 32,808,960 bytes (31.29 MiB) | 1 / 31 ms | 0.271 ms |
| Assignment 3 release, traced, 120 Hz | 7.465 / 10.466 / 12.989 | 1 / 600 | 33,079,296 bytes (31.55 MiB) | 1 / 30 ms | 0.189 ms |

The untraced allocation rate fell from 311.5 MiB/s to 6.26 MiB/s, a 98.0% reduction. Warm live updates reuse the unchanged immutable candle prefix and primitive indicator state. The same bar/revision/indicator oracle checks late corrections, tombstones, append and historic insertions against complete reconstruction. The single 128-bar historical insertion still takes 11.24 ms in the untraced run and 9.47 ms under tracing. Current layout, draw and GPU P99 in the untraced run were 2.932, 2.019 and 1.512 ms, respectively. These slices overlap or sit on different paths and should not be added to infer frame latency. The first optimized 100K attempt observed a 30 Hz mode and logged no qualifying frame samples. It stays in `physical-matched/` and cannot establish the 120 Hz comparison.

The five-second traced window joined 598 application frames to actual SurfaceFlinger presentations. FrameTimeline classified 596 on time, one early and one unspecified. The 597 gaps measured 8.331 / 8.375 / 8.425 ms P50/P95/P99, with 8.963 ms maximum and no gaps above 12.5 ms. FrameTimeline also labeled the 596 on-time frames as buffer stuffing. A displayed interval near 8.33 ms can coexist with an app completion beyond 8.33 ms, buffered input and an app deadline miss. The trace recorded two systrace parser errors outside the reported FrameTimeline query. See `chart-presentation.sql` and `chart-presentation.log`.

| Other physical native chart repeat | App frame P99 | Previous app P99 |
| --- | ---: | ---: |
| Moving crosshair, 1K | 11.249 ms | Approximately 15 ms |
| Mixed, 1K at 100/s | 12.486 ms | 13.37 ms |
| Mixed, 1K at 1,000/s | 12.080 ms | 13.45 ms |
| Mixed, 10K at 100/s | 13.712 ms | 14.17 ms |

The display can downshift to idle modes. Rendering uses Choreographer/Compose callbacks only while work is pending. Gesture inertia integrates real frame time. Visual quote and candle publications can be consolidated on a display frame after the underlying ordered data has been processed. Pixel-space candle aggregation preserves extrema and gap boundaries without altering authoritative prices, volumes or identifiers. The chart workload's 120 Hz FrameTimeline result applies only to its five-second synthetic window. The engineering reference intervals are 8.33 ms at 120 Hz, 6.94 ms at 144 Hz and 6.06 ms at 165 Hz. This panel offers physical 60, 80 and 120 Hz modes among its choices. Physical 90, 144 and 165 Hz device qualification is still open. [Android frame clock](https://developer.android.com/reference/kotlin/androidx/compose/runtime/MonotonicFrameClock) [Perfetto FrameTimeline](https://perfetto.dev/docs/data-sources/frametimeline)

## Verified regression checkpoints

- `rust-release-deterministic.log`, `rust-debug.log`, `clippy-final.log` and `rust-tests.log` record locked release/debug builds, warnings-denied all-target/all-feature Clippy, and 67 normal Rust tests. `cargo fmt --all -- --check` passed.
- `database-regression-retry.log` contains 167 passing PostgreSQL labels. The first retry used the resolved absolute PostgreSQL bin location after a relative-path launcher interruption.
- `execution-regression.log` verifies the independent ledger, four order types, signed prices, guarded competing exits, unknown order and rejection reconciliation, subscriber lease replay and revocation, worker exit, exact replay, and an 18-table logical restore. All migrator bytes are unchanged. This suite began before the final fixture-price adjustment, which affects only the opt-in mobile synthetic driver. The mobile wire test specifically verifies the adjusted driver.
- Android debug and release builds, lint and 10 JVM tests completed. The JVM tests include the full 100K series equivalence check and exact order field boundaries. Logs are in `android-journal.log` and `android-oracle.log`.
- `integrity.json` records 64 unchanged migration/source hashes and seven unchanged benchmark ZIP files. Git comparison reported zero changes to the original catalog, execution and history migrations and bootstrap.

## Integrated release measurements and saved screenshots

The release APK on the Samsung opened discovery, resolved the synthetic currency option, loaded historical candles and live quotes, selected an account, accepted exact native buy and sell tickets, displayed the exchange-accepted order, showed broker funds, ran the chart with working-order overlay state, amended the buy order, and observed a partial fill. The test interrupted its USB mappings for both HTTPS and WSS while the app was backgrounded and the independent broker continued running. The release app cold-started during the interruption. After the mappings were restored, it recovered the completed order and exact fills of 0.5 at 2.000. The separate sell order was then cancelled and switching to Account B showed an empty scoped order page. The test used unchanged device accessibility preferences, including font scale 1.3. Scroll lookup failures on clipped controls are retained separately as harness failures.

| Evidence | Artifact below `target/phase-5-assignment-3/` |
| --- | --- |
| Release exact ticket and exchange acceptance | `release-device-flow/02-exact-ticket.png`, `03-placement.png` |
| Broker-observed funds and margin | `release-device-continue/04-broker-funds.png` |
| Chart and order history | `release-device-after-sell/05-trading-chart.png`, `06-details.png` |
| Process restart and recovered fills | `release-device-recovery/07-recovered-fills.png`, `relaunch-offline.txt` |
| Cancellation and account isolation | `release-device-cancel/08-cancellation.png`, `09-separated-account.png` |

The 12-swipe integrated chart workload used the existing market and execution fixture with working order overlays. The release app completed frames in 6.784 / 12.804 / 15.289 ms P50/P95/P99 untraced and 6.798 / 9.581 / 12.585 ms traced, based on the latest 120 frame records in each run. The corresponding frame-deadline counts were 8/120 and 4/120. The available intended-vsync-to-display P99 was 25.380 ms without tracing and 33.453 ms with tracing. The latter statistic includes the presentation pipeline; it measures something different from app completion.

The 8.8-second overlay trace contained 409 app-layer slices and three app deadline misses, one of those also attributed to the SurfaceFlinger CPU deadline. It includes idle gaps between distinct injected swipes. Joined SurfaceFlinger presentations had an 8.333 ms median interval; 39/408 intervals measured at least 12.5 ms. A 399.461 ms P99 across the entire trace primarily reflects pauses and adaptive draw cadence in this intermittent workload. The sampled main thread ran for 2,354.7 ms with a longest runnable slice of 1.61 ms, and RenderThread ran for 1,165.6 ms. This attributes the sample to app/UI and rendering work as well as display pacing without isolating a single cause for every missed frame. The standalone chart comparison isolates the incremental finance work. A matched overlay-disabled integrated control is still needed for an overlay cost claim.

The observed cold Activity launches took 161 ms and 166 ms. The first successful handset command receipt took 87.9 ms measured around the client call and local journal write. The fixture's deliberately staged venue acceptance and fill transitions are separate from application responsiveness and are not latency budgets. Device runtime logs report 4.4–5.4 MB of ART allocations per five-second idle chart/connected window in one sample range and approximately 10.7 MB during the order-entry window. Client event-journal log times subtract the Windows recording timestamp from the Android clock. Raw values are preserved, but they cannot establish reliable cross-host event presentation latency without calibrated clocks and per-event frame correlation.

The 45-second standalone 120 Hz workload consumed all 4,500 offers, recorded 5,401 app frames with two deadline misses and a 13.953 ms completion P99. ART allocated 272,027,648 bytes, about 5.77 MiB/s, with six GCs and 193 ms of reported GC time. One page insertion took 13.844 ms. Sampled USB-connected thermal status was 0, with active readouts after the run at 41.0 °C AP, 37.4 °C battery and 38.0 °C skin. Cached readings are also present in the raw dump. This is a finite sustained trial on one Samsung and does not qualify market-session thermals, power draw or app-wide 120 Hz behavior.

## Reproduction and limits

Run from the repository root with the local disposable certificate and PostgreSQL 18.7 tools. The isolated chart fixture loads TimescaleDB 2.32.1 from the supplied PostgreSQL installation.

```powershell
$pg = (Resolve-Path target/phase-3r/pg187-lab/pgsql/bin).Path
cargo build --locked --offline --release --bin parity-gateway
& scripts/run-mobile-fixture.ps1 -PgBin $pg -Execution -VerifyExecution Lifecycle -Seconds 240
& scripts/run-mobile-fixture.ps1 -PgBin $pg -Execution -SessionSeconds 5 -VerifyExecution Expiry -Seconds 30
& scripts/run-mobile-fixture.ps1 -PgBin $pg -VerifyExecution Disabled -Seconds 30
# For release phone tests, keep this launcher active in its own shell.
& scripts/run-mobile-fixture.ps1 -PgBin $pg -Charts -Execution -Seconds 600 -SessionSeconds 600
```

Use ADB reverse mappings to the fixed localhost fixture ports 8790 and 8791 and a release APK built with the fixture CA. Run `scripts/profile-mobile-execution.py --serial <authorized-device> --output <artifact-directory> --trace` against fresh fixture accounts. The runner has separate continuation points for accepted orders. Use `experiments/elite-chart/run-benchmark.py --engine parity --case 7 --serial <authorized-device> --output <artifact-directory> --refresh 120` for the five-second chart and add `--duration 45000` for the longer untraced run.

The mobile fixture keeps the original trusted outbox admission limits. Subscriber ACKs advance a specific account cursor and are separate from a trusted external publisher drain. Very long runs may hit the retained undelivered-event bound. Broker account observations expose quantity and no entry price. The app plots individual broker fills and leaves position cost basis for a separately authorized accounting scope. Exchange-specific assumptions in the mock counterparty are confined to the fixture. Multi-client mobile scale, calibrated input-to-photon and execution-event presentation latency, longer thermal and power evidence, other panels, premium UI refinement and all outstanding historical and execution production gates remain open. [Phase 3 gates](PHASE_3_FINAL.md) [Phase 4 gates](PHASE_4_FINAL.md)

## Execution and recovery evidence

The fresh IPv4 loopback lifecycle run verified all four order types, exact lot and tick enforcement, stale catalog and stale order refusal, unsupported validity, same-key duplicate submissions, conflicting reuse, account isolation, market IOC, unfilled IOC expiry, and both stop trigger histories. A buy limit of 1.995 stayed working at the fixture's 2.000 price, was amended to 2.010 at the observed order version, and filled 0.5 twice at 2.000. A further amendment using the final version was refused. The independent account observation increased by the exact 1.0. A valid guarded exit restored the starting quantity. The same exit expectation was then rejected by the broker once the position had changed.

The wire test deliberately left the first delivery unacknowledged, waited for the specified two-second lease to expire and confirmed the same event identity returned with a different claim. It refused the old claim and the other account's claim. Nine contiguous events advanced through the ordered outbox. Earlier attempts preserved the timing failures: the original broker filled before the mutable-state assertion, and the Windows localhost IPv6-first connection could consume the short ACK lease. The final run used the certificate's verified IPv4 SAN and kept the lease and timeout budgets. The separate five-second session-expiry and execution-disabled cluster tests also passed.

This local wire run recorded 12 successful mutation requests at 16.0 ms median and 62.0 ms maximum, 206 order projection requests at 15.0 ms median, and subscriber claim/ACK medians of 16.0/15.0 ms. These are pinned HTTPS request latencies measured from the Windows client. As a separate example, the original device order audit recorded 37.7 ms from durable acceptance to dispatch arm and 53.4 ms from durable acceptance to the first broker report, all measured on the backend clock. Deliberate synthetic venue and fill delays are separate. [Lifecycle log](../target/phase-5-assignment-3/wire-lifecycle-loopback.log) [Expiry log](../target/phase-5-assignment-3/wire-expiry.log) [Disabled route log](../target/phase-5-assignment-3/wire-disabled.log)

The same 100K chart workload observed the Samsung's 60 Hz mode, processed all 500 offered updates, and recorded 301 frame samples, one app deadline miss and 20.382 ms app P99. App completion includes the asynchronous pipeline and the shorter 120 Hz results do not imply the app should impose a fixed rate. The freshest core history integration passed against a separate TimescaleDB cluster. All release Rust binaries compiled. [60 Hz workload](../target/phase-5-assignment-3/physical-100k-60hz/7-100000-100-mixed-parity/result.json) [Core history verification](../target/phase-5-assignment-3/history-regression.log)

## Final physical regression and watchlist measurements

Three Samsung instrumentation tests passed after the test scrolled the instrument page to reveal the chart at the device's 1.3 font scale. The initial run had two passes and one accessibility-node lookup failure before the chart canvas entered the viewport. The corrected run kept the same chart and historical assertions and exercised live candle delivery, timeframe selection, discovery and venue identity, watchlist persistence, lifecycle recreation and logout. No device accessibility setting was changed. [Final device test](../target/phase-5-assignment-3/android-device-final.log) [First result](../target/phase-5-assignment-3/android-device-instrumentation.log)

The release watchlist held ten distinct catalog listings. Each traced and untraced scroll trial injected 12 swipes. Navigation alternated Discover, Watchlists, Orders and Settings with intentional pauses. App frame summaries use the window records retained by Android. Zero-flag filtering reduced the sample counts shown below.

| Integrated release workload | App P50 / P95 / P99 (ms) | Android deadline misses |
| --- | ---: | ---: |
| Watchlist, untraced | 4.731 / 7.313 / 13.701 | 1 / 92 |
| Watchlist, traced | 4.702 / 5.919 / 7.138 | 0 / 89 |
| Navigation, untraced | 5.153 / 11.632 / 16.446 | 5 / 50 |
| Navigation, traced | 5.722 / 12.433 / 22.524 | 9 / 51 |

The watchlist trace includes 47 dropped app-layer frames, 504 on-time presentations, and one late GPU-attributed presentation. The trace omitted process names. Joining by the independently verified SurfaceFlinger PID found 511 presentation intervals with 8.333 / 41.660 / 124.933 ms P50/P95/P99 and 40 at or above 12.5 ms. The swipes include quiet gaps. The narrower app completion sample cannot represent all presented or dropped frames in that trace. The navigation trace includes nine dropped app-layer frames and two app deadline misses, one combined with a SurfaceFlinger CPU miss. Joined navigation presentations include deliberate pauses between taps. The app used about 98.8 MiB PSS and 202.3 MiB RSS at the end of the watchlist/navigation run. Thermal status sampled after the run was 0 under USB power. [Watchlist raw results](../target/phase-5-assignment-3/watchlist-device/watchlist.json) [Navigation raw results](../target/phase-5-assignment-3/watchlist-device/navigation.json) [Watchlist trace query](../target/phase-5-assignment-3/watchlist-presentation-by-pid.log) [Navigation trace query](../target/phase-5-assignment-3/navigation-presentation.log)

The five-second 1K moving-crosshair repeat observed a 120 Hz display. It recorded 11.249 ms P99 untraced with 19 app budget misses in 480 frames, and 13.531 ms traced with 54 in 478. The traced GPU P99 was 1.357 ms. FrameTimeline joined 477 app surfaces to display frames, ten late app deadline classifications among them. Android FrameMetrics and FrameTimeline use different deadline boundaries. Presentation gaps measured 8.334 ms median and 50.000 ms P99, with 54/476 above 12.5 ms. The synthetic driver moves across discrete candle positions. Repeated positions need no new frame, so these intervals also include intentional no-op frames. The comparison measures this fixed crosshair workload and instrumentation sensitivity. The absolute worst-case and input-to-photon performance remain open. [Crosshair trace query](../target/phase-5-assignment-3/crosshair-presentation.log)

An independent wire test discarded the body of an accepted mutation response, signed out, renewed the same fixture account session and used the original key. Status recovered the same stored receipt, resubmission returned that receipt, and the ordered audit recorded one dispatch. This tests client receipt loss over HTTPS. The handset interruption test separately covers post-partial-fill process recovery. It does not force a process death during the precise receipt window. [Receipt recovery](../target/phase-5-assignment-3/wire-receipt-loss.log)

The device screenshots include an order line labeled `Limit 10.015` in the current candle range, the ten-listing watchlist, and the earlier app captures. [Chart with working limit](../target/phase-5-assignment-3/chart-snapshot/11-chart-latest-order.png) [Watchlist](../target/phase-5-assignment-3/watchlist-device/10-watchlist.png) [Recovered exact fills](../target/phase-5-assignment-3/release-device-recovery/07-recovered-fills.png)

## Engineering recommendation and handover

Advance the verified fixture-only implementation to Phase 5 owner review. Modern display callbacks and bounded frame publication are implemented and measured on this Samsung in its 60 and 120 Hz modes. Standalone chart allocations improved substantially. App-frame tails still exceed the 120 Hz reference across chart, watchlist or navigation trials, and sparse or dropped presentations persist in some traces. The measured paths cover one physical device and finite synthetic trial windows.

Physical 60/120 Hz qualification still requires representative screens, simultaneous load and longer runs. Physical 90, 144, 165 and future faster modes require supporting hardware. Battery drain, sustained thermal headroom and human input-to-photon latency need calibrated measurements under normal device power and realistic duty cycles. The fixture bolsters existing execution tests, including bounded refusals and uncertain broker outcomes. Dedicated handset fault trials for BUSY, actively unknown broker order state and hard-kill during in-flight local submission remain open. An authoritative average entry price is absent from the broker account observation, so current chart markers show sourced orders and individual fills. Position-entry and broker margin-requirement display await source fields. Premium UI evaluation includes screen-reader action discovery, larger-font scrolling controls and dense chart label layout. Phase 3 and 4 production and capacity gates remain open. Phase 6 has not started.

The independent source, regression and benchmark results are under `target/phase-5-assignment-3/`. The failed runs remain alongside their successful follow-ups. To resume any verification, first check the report's corresponding raw artifact and only repeat the affected scenario. The final local commit contains the implementation, test harnesses and this report. Local fixture credentials, certificates, traces, screenshots, benchmark archives and source artifacts are outside the commit.

### Matched marker rendering cost

The final order-marker probe ran control, markers, markers, control on the Samsung using the same release APK, 100K retained candles, 100 updates/s, five seconds, one history insertion, identical visible geometry, and an observed 120 Hz display mode. The marked view added a working limit line, a stop line and a fill dot. All four runs processed 500/500 updates and preserved the exact last candle.

| Trial | App P99 (ms) | Draw P99 (ms) | GPU P99 (ms) | Android deadline misses | ART bytes allocated |
| --- | ---: | ---: | ---: | ---: | ---: |
| Control 1 | 12.030 | 1.965 | 1.471 | 1 / 602 | 33,038,336 |
| Markers 1 | 12.786 | 2.215 | 1.464 | 1 / 600 | 32,972,800 |
| Markers 2 | 15.000 | 2.359 | 5.705 | 2 / 600 | 32,907,264 |
| Control 2 | 14.397 | 2.171 | 5.572 | 2 / 599 | 32,907,264 |

Within the adjacent pairs, the marked trial increased app P99 by 0.603–0.756 ms and Draw P99 by 0.188–0.250 ms, with unchanged miss counts and near-identical allocation. GPU tails rose in both later trials. The results quantify a small rendering-path cost for three fixed markers in this experiment. The integrated release gestures cover subscription and UI work separately. A production workload with a high density of orders or changing markers remains outside the probe. [First control](../target/phase-5-assignment-3/overlay-probe-control-1/7-100000-100-mixed-parity/result.json) [First marker run](../target/phase-5-assignment-3/overlay-probe-markers-1/7-100000-100-mixed-parity/result.json) [Second marker run](../target/phase-5-assignment-3/overlay-probe-markers-2/7-100000-100-mixed-parity/result.json) [Second control](../target/phase-5-assignment-3/overlay-probe-control-2/7-100000-100-mixed-parity/result.json)
