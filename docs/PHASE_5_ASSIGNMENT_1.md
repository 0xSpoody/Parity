# Phase 5 Assignment 1 native Android fixture

The architecture package was verified against all 13 saved hashes and committed locally at `ab195b3`. The owner approved Kotlin and Jetpack Compose for this fixture-only native shell. Both Canvas chart hosts remain candidates. No order, portfolio, research or historical chart implementation is part of this assignment. [ADR 0010](decisions/0010-native-android-fixture-architecture.md) · [Phase 5 conditional entry](PHASE_5_ENTRY_PROPOSAL.md)

## What runs

- `android/` is one native Android project with a single Compose activity. Discover uses named and symbol search, type/venue/segment filters and bounded continuation. Details show a specific listing, exact price, quote age and freshness, best bid/offer, available ordered depth and dated terms. History is a chart host placeholder. Settings exposes fixture status, reconnect, and logout/clear. Execution is disabled.
- Watchlists store names, order and permanent instrument/listing UUIDs in app-private preferences. Multiple lists may share a listing. A watchlist does not retain pricing, market history, provider secrets or broker state. The fixture supports up to five lists and 50 keys per list. Reorder and remove operate on stable keys. Navigation and last detail selection restore independently of feed data.
- `parity-gateway mobile-fixture` starts two loopback-only TLS listeners in one process. The catalog reader reuses the authoritative schema, forward migrations and indexed Rust runtime search from a fresh disposable PostgreSQL cluster. It seeds the existing Phase 4 synthetic fixtures and adds two synthetic cash listings with one permanent instrument identity. The normal synthetic adapter, market normalization, engine, gateway subscription handling and Protobuf framing produce the live data. The historical, candle and execution subsystems are not modified.
- HTTPS exposes `/mobile/v1/search`, `/mobile/v1/instruments/{instrument}` and `/mobile/v1/health`. Detail identity includes the optional `listing` UUID and checks the pair. Requests bear `X-Request-ID` and fixed synthetic session identity. JSON v1 replies echo the UUID and use decimal strings for terms and nullable exact facts. Market data use the existing v1 binary WSS contract at `/gateway/v1`. Catalog pagination adds a 60-second bounded opaque fixture cursor backed by existing generation-scoped search. Malformed framework-level request forms may return an HTTP error before a reply body is generated. Fixture data are served with `Cache-Control: no-store`.
- The app pins the fixture certificate provisioned at build time and validates the localhost hostname with standard TLS. URLs are fixed at `https://localhost:8791` and `wss://localhost:8790`, with redirects and cleartext disabled. ADB reverse can forward only the explicit local ports for development. The repeatable synthetic bearer is a disposable test marker and conveys no authority to a production or partner endpoint. There is no broker adapter, runtime URL override, real token storage, dispatch surface or external deep-link entry. Client account/login are local fixture scope. Production identity and permissions remain separate work.

## State and recovery

The app validates UUIDs, precision, bounds, subscription revision, gateway instance, connection, catalog generation, increasing watermark and contiguous sequence before applying each envelope. It decodes ordered frames on a background coroutine. Depth deltas require a synchronized image. The app never subscribes to trades or execution updates in Assignment 1. It fails closed on wrong records, terminal resync, stale catalogs and a bounded inbox overflow. Disconnect, backgrounding and failed snapshots explicitly stale prices and withdraw synchronized depth. A replacement connection obtains a new dictionary and verified snapshot. Gateway snapshots provide no claim of missed-history recovery. [Client code](../android/src/main/java/dev/parity/mobile/Market.kt) · [Actual gateway wire](../protocol/gateway/v1.proto)

One socket serves the active route. Per-listing `StateFlow` updates publish only affected rows on the main thread. Navigation and search are separate state. The rendered list uses stable permanent listing keys and lazy placement. This implementation cancels and reopens the socket when a debounced selector set changes. It does not send incremental replace-set revisions on the existing connection. The union is deduplicated and no second per-instrument socket exists. Keeping authenticated in-place resubscription is a follow-up if measured navigation churn justifies it. Application search debounces nonempty queries and cancels HTTP calls. Reconnect uses a six-attempt budget with capped backoff. The fixture backend pins one catalog generation and fences the stream on a new publication, expiry or database error. Restart the disposable service to serve the new generation. Device-side flags and the server's immutable grants protect the fixture path. [App state](../android/src/main/java/dev/parity/mobile/AppModel.kt) · [Fixture service](../src/gateway_cli/mobile.rs)

## Build and run on Windows

Use JBR 25.0.4 or a verified Gradle-compatible JDK with Android SDK Platform 37 and Build Tools 36.0.0. The checked-in wrapper is Gradle 9.5.0 with distribution SHA-256. The fixture uses AGP 9.3.1, Kotlin/Compose compiler 2.2.21, Compose BOM 2026.06.01, Java target 17 and the committed dependency lock. `protoc` 33.5 generates lite Java classes from the repository schema at build time. The fixture runtime is `protobuf-javalite` 4.33.5. The transport uses OkHttp 4.12.0. These dependency choices are limited to the isolated release and debug fixture builds. The APK named release is locally signed and profileable for measurement. Production signing and compiler/size qualification are open.

Generate a short-lived disposable localhost certificate with OpenSSL. The key stays under ignored `target/`; the APK packages only the public certificate. Use a fresh emulator for the first run. Remove both port forwards when finished.

```powershell
$env:JAVA_HOME = 'C:/Program Files/Android/Android Studio/jbr'
$env:ANDROID_HOME = 'C:/Users/kasin/AppData/Local/Android/Sdk'
$lab = 'target/phase-5-assignment-1'
New-Item -ItemType Directory -Force $lab | Out-Null
openssl req -x509 -newkey rsa:2048 -sha256 -days 3 -nodes -subj '/CN=localhost' `
  -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' -addext 'extendedKeyUsage=serverAuth' `
  -keyout "$lab/localhost.key" -out "$lab/localhost.crt"
$ca = (Resolve-Path "$lab/localhost.crt").Path
$protoc = (Resolve-Path 'target/phase-2d-r/tools/protoc.exe').Path
android/gradlew.bat -p android -PparityProtoc="$protoc" -PparityFixtureCa="$ca" `
  assembleDebug assembleRelease testDebugUnitTest assembleDebugAndroidTest lintDebug
cargo build --release --locked --offline --bin parity-gateway
.\scripts\run-mobile-fixture.ps1 -Seconds 420
```

Run the launcher in its own terminal and wait for `MOBILE_FIXTURE_READY`. Gradle is repeatable offline with `--offline` after the locked dependencies are cached. PostgreSQL defaults to the installed 18 series binaries and can be set with `-PgBin`. Python host verification requires only the standard library.

```powershell
$serial = 'emulator-5570'
adb -s $serial reverse tcp:8790 tcp:8790
adb -s $serial reverse tcp:8791 tcp:8791
python scripts/check-mobile-fixture.py --ca target/phase-5-assignment-1/localhost.crt
adb -s $serial install -r android/build/outputs/apk/debug/Parity-debug.apk
adb -s $serial install -r android/build/outputs/apk/androidTest/debug/Parity-debug-androidTest.apk
adb -s $serial shell am instrument -w dev.parity.mobile.fixture.debug.test/androidx.test.runner.AndroidJUnitRunner
adb -s $serial install -r android/build/outputs/apk/release/Parity-release.apk
adb -s $serial shell am start -W -n dev.parity.mobile.fixture/dev.parity.mobile.MainActivity
python scripts/profile-mobile-fixture.py --serial $serial --reset-fixture --output target/phase-5-assignment-1/release-profile
adb -s $serial reverse --remove tcp:8790
adb -s $serial reverse --remove tcp:8791
```

## Measured emulator evidence

The scope was a Windows-hosted accelerated API 37 / Android 17 emulator with one 60 Hz mode, 1080×2400 and 420 dpi. The release timing build used local signing. The Rust fixture offered 100 synthetic source records/s in an isolated run. One 420-second run processed 41,183 observations; heartbeat and other controls do not count as applied financial observations. Browser transport and production Android devices were outside this lab.

| Measurement | Observed result and boundary |
| --- | --- |
| Catalog API, 25 verified IPv4 HTTPS searches | Host P50 5.89 ms, P95 25.82 ms, P99 27.04 ms. Includes fresh TLS connection, fixture query, response and body read. The first localhost dual-stack host probe showed ~2.05 s P50. It is preserved separately. Use verified IPv4 loopback to keep this connection setup effect out of catalog comparison. |
| Cold release starts | The final three emulator `am start -W -S` samples were 2,573 / 1,172 / 1,390 ms. An earlier run recorded 785 / 923 / 780 ms. Activity display and first live data have separate clocks. |
| Live watchlist scrolling | Final release reported 145 Android `gfxinfo` frames across six swipes, P50 24 ms, P95 34 ms, P99 38 ms, with 30/145 janky. Earlier release captured 142 frames, P50 31 ms, P95 65 ms, P99 85 ms, with 51/142 janky. The watchlist had ten saved listings, nine live. Final PSS was 51.0 MiB. Emulator GPU histogram tails require separate validation before interpreting GPU performance. |
| Live decode and publication | Frame and per-row publication counters are separate from source records and rendered frames. A final 18-selector watchlist connection took 172.52 ms from starting the socket through the applied snapshot. Its first 128 decoder callbacks averaged 0.30 ms and produced 171 changed row publications. During discovery, 1,792 callbacks averaged 0.23 ms and produced 2,521 row publications. These sums cover decode and local validation/processing, independently of main-thread posting and UI presentation. |
| Release reconnection | The test redirected the WSS reverse mapping to an unused host port and recreated the process. The app showed “Refreshing snapshot.” After restoring the mapping, the fixture reconnected and produced a 32.06 ms socket-to-applied-snapshot sample. Harness recovery-to-observed-live was 2,672 ms, including retry scheduling and accessibility polling. The ten-entry watchlist restored from persistent identities. |

The first scrolling run overlapped local build activity. It is useful as a functional fixture measurement and contains no physical frame-rate guarantee. Main-thread scheduling, allocation frequency, GC attribution, power, thermal effects, high-refresh-rate behavior and large list limits remain unqualified. The original Phase 5 two-host chart probe remains separately preserved. [Chart evaluation](PHASE_5_CHART_EVALUATION.md)

Actual release screenshots are recorded in `target/phase-5-assignment-1/release-profile-final/`, alongside frame and memory logs. They show discovery, a currency derivative, the watchlist, and the explicit reconnect state. A separate 10-second emulator scroll trace is saved as `target/phase-5-assignment-1/assignment1-scroll.pftrace`. The trace is available for scheduler inspection. These recordings do not establish physical device CPU, allocation or thermal limits.

## Verification and traceability

- Offline locked Android debug and local release builds, four JVM tests, two API 37 emulator instrumentation tests and Android lint completed. Tests covered exact Rust-generated snapshot and wide-volume fixtures, zero versus absent values, same-instrument cross-venue keys, a skipped sequence, actual fixture TLS/Protobuf, search and detail navigation, watchlist creation and saved order, background/resume, Activity recreation and logout. The first Espresso-backed test attempt exposed an API 37 hidden-input method removal. The passing fixture drives the public Android instrumentation interface. Lint completed with test-fixture backup/tooling warnings. Generated JVM Protobuf emits the existing `sun.misc.Unsafe` deprecation warning on JBR 25.
- Verified the fixture's HTTPS authority, token rejection, request correlation, venue filters, exact option terms and bound cursors in the host checker. The transport fails ordinary untrusted certificate validation. The initial feed recovered correctly after restoring depth-image-first ordering in the synthetic generator. A new Rust regression exercises that path without altering normal market-source data or the public gateway schema.
- Rust formatting, warning-denied all-target/all-feature Clippy, 67 existing and new tests, and a locked release gateway build passed. Compared all 64 original reference hashes including 14 authoritative catalog migrations and 50 source artifacts, three history migrations, three execution migrations and seven Phase 3R benchmark archives. Earlier 167-check PostgreSQL evidence is retained. The new integrated fixture separately ran the authoritative catalog migrations on its own disposable database. No new canonical migration was introduced.
- The RustSec snapshot retained the existing `rsa` and `libsqlite3-sys` lockfile findings and the active Chrono maintenance advisory. The earlier execution review documented the target-graph boundaries. Requalify the active graph and Android runtime dependencies before any external release. [Phase 4 security review](PHASE_4_FINAL.md)

## Physical-device qualification procedure

Connect an explicitly authorized physical device by USB or paired wireless ADB. Record model, build/API, `adb shell wm size`, `wm density`, supported and active display modes from `dumpsys display`, network and test conditions. Select the serial on every command. Use an isolated synthetic fixture and the same reverse/TLS route above. Install both debug and locally signed fixture release. Run instrumentation in debug and measure startup, scrolling, navigation, stream and recovery in release. Verify no fixture-network fallback, explicit stale state during a loss, and exact resnapshot after restoring localhost. Capture `adb shell am start -W -S`, `dumpsys gfxinfo dev.parity.mobile.fixture framestats`, `dumpsys meminfo`, tagged `ParityFixturePerf` logs, scheduler/GC/CPU and a Perfetto FrameTimeline trace. Use `adb shell perfetto --help` to confirm available data sources on each device. Run 60, 90 and 120 Hz where supported, compare 1/10/larger watchlists with the same offered source rates and record actual redraws. Power, thermal, allocation and touch-to-present qualification requires repeated controlled physical measurements. [Original measurement plan](PHASE_5_CHART_EVALUATION.md#proposed-device-and-performance-matrix) · [Perfetto FrameTimeline](https://perfetto.dev/docs/data-sources/frametimeline)

## Remaining scope

Assignment 2 remains the comprehensive chart, viewport/history loading and physical renderer decision. Assignment 3 remains the synthetic trading and reliable execution events UI. Dedicated Linux, authorized providers, actual brokerage integration, physical mutation interlock, retention/capacity, RPO/RTO and off-host recovery remain open. The Phase 3 sustained 100,000/s and burst 500,000/s objectives remain unmet. Phase 4's 37.76 ms acceptance P99 and 3.61 s dispatch-age P99 remain the recorded workload evidence. The proposed 10 ms acceptance objective and sustainable throughput remain unqualified. [Phase 3](PHASE_3_FINAL.md) · [Phase 4](PHASE_4_FINAL.md)
