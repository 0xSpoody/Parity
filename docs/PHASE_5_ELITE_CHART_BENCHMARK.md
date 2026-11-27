# Parity financial renderer benchmark

The reviewed Assignment 2 checkpoint is `f013213`. The prior catalog, historical retrieval, authorization, exact session history, Rust analytics and live editions are outside the renderer comparison. Assignment 2 already compared Compose Canvas and custom Android View. Those tests remain in the original report. [Assignment 2](PHASE_5_ASSIGNMENT_2.md)

## Candidates and boundary

| Candidate | Evaluated surface |
| --- | --- |
| Parity | The production Compose Canvas painter, exact chart and indicator components, and exact legend projected into the separate benchmark APK. |
| TradingView Lightweight Charts | The official Android wrapper 5.2.1 as published to Maven Central. The unmodified artifact contains the Lightweight Charts JavaScript 5.2.0 bundle. It uses the device's Android System WebView. The fixture displays attribution and links to TradingView. [Android integration](https://tradingview.github.io/lightweight-charts/docs/android) · [Android releases](https://github.com/tradingview/lightweight-charts-android/releases) |
| SciChart Android | Skipped. The free trial is account-bound and requires an issued runtime key. The measured rows contain no SciChart samples. [Android licensing](https://www.scichart.com/licensing-scichart-android/) |

The benchmark APK has only synthetic input and no Internet permission. It pins the downloaded AAR/JAR artifacts under ignored local storage and reuses the production files through the Android Gradle generated-source API. The TradingView SDK and WebView dependencies do not enter Parity's runtime graph. The native Android wrapper uses Float coordinates. The harness verifies integer tick and quantity transfer within the exactly representable Float range and keeps the original coefficients and volume for the legend. This case does not establish tolerance for full-range production coefficients, wide volume, historical mutation semantics or a new provider contract. [Artifacts](../experiments/elite-chart/fetch-vendor.py)

## Method

The controlled comparison drives candlesticks, their volume and the same nine-period SMA/EMA over deterministic candles, sessions and exact volume. The common application generates every offered active-candle amendment and publishes the newest amendment at a display opportunity. All offered edits target the same current interval in this workload. The harness records offered and coalesced counts explicitly. It does not use latest-value coalescing for distinct authoritative corrections. A 128-candle history page is prepended once during every mixed trial. A bounded, programmatic viewport follows the same pan, pinch-equivalent zoom and moving-crosshair trajectory across candidates. The separate integrated app uses Android-injected touchscreen swipes and its actual Rust/TLS fixture for the original crosshair defect. A programmatic command-to-draw measurement and a host-injected gesture do not measure human touch-to-presentation.

The five-second trials request a window display mode without changing global phone settings. The harness records both the app mode and the compositor's mid-workload display state. Android Window FrameMetrics report per-frame total time, eligible deadlines, GPU duration where available, and input/layout/draw segment durations. The harness records ART allocated bytes and GC in the APK process. WebView renderer heap and GC live in a separate Chromium process and require separate attribution. The TradingView measurements include a WebView no-op callback, official bridge readback, and a visual-state barrier after dispatch. These are separate from dispatch CPU wall time and vendor GPU utilization. Exact readback checks the most recent OHLC and volume. The native timed running model is the production data projection. A timer can offer more than one update in a frame. The raw counts and sampled latency distributions state what actually happened.

### Reproduction

```powershell
$serial = '<authorized adb serial>'
$env:JAVA_HOME = 'C:/Program Files/Android/Android Studio/jbr'
$env:ANDROID_HOME = 'C:/Users/kasin/AppData/Local/Android/Sdk'
python experiments/elite-chart/fetch-vendor.py
android/gradlew.bat -p experiments/elite-chart --offline assembleRelease
adb -s $serial install -r experiments/elite-chart/build/outputs/apk/release/parity-elite-chart-release.apk
python experiments/elite-chart/run-benchmark.py --serial $serial --refresh 120 --output target/chart-elite/device-run
```

Use the isolated catalog/history fixture and reverse ports from Assignment 2 for integrated crosshair tests. Install the Assignment 2 and current Parity releases successively. Run the same `scripts/profile-mobile-charts.py --crosshair-split --warm-pages 0` workload on each build. Keep the four raw timing trials, graphics trace and actual chart capture. [Fixture setup](PHASE_5_ASSIGNMENT_2.md#reproduction)

## Device and crosshair diagnosis

The assignment uses a locally authorized Samsung SM-S921B, Android 17/API 37, arm64, Samsung SoC identifier `s5e9945`, ten logical CPUs, 7,397,292 KiB OS-visible RAM and Xclipse 940 via ANGLE on Vulkan 1.3.304. Its physical display is 1080×2340 at 480 dpi with adaptive modes up to 120 Hz. Reported idle mode before the integrated benchmark was 24 Hz. Thermal status was 0, with the battery sensor at 37.5 °C in the first snapshot. The device's reported WebView package is `com.google.android.webview` 158.0.8127.46. Trial-specific display and thermal evidence is collected separately. The emulator is useful for smoke tests and prior deficit attribution.

| Integrated crosshair workload | Frame P99, untraced | Frame P99, traced |
| --- | --- | --- |
| Windows emulator, Assignment 2 build | 76.63 / 111.18 ms | 174.59 / 152.30 ms |
| Samsung physical device, Assignment 2 build | 15.07 / 9.16 ms | 14.64 / 14.90 ms |
| Samsung physical device, optimized build | 15.61 / 15.36 ms | 15.27 / 15.17 ms |

Each ABBA run used the integrated release application, the same live synthetic fixture rate and 12 injected crosshair swipes with volume, SMA and EMA. Each trial retained 119–120 eligible frame timings. On the phone the trace-on arms neither reproduced the earlier 98.3 ms tail nor showed the emulator's trace penalty. The original 98.3 ms result remains valid for its recorded emulator workload. [Emulator ABBA](../target/chart-elite/crosshair-baseline/summary.json) · [Physical baseline](../target/chart-elite/physical/crosshair-baseline-03/summary.json) · [Physical optimized](../target/chart-elite/physical/crosshair-optimized/summary.json)

The optimization moves the exact legend into its own invalidation scope, caches formatter and text values, reads selection in the draw phase and reuses a hardware display list for grid, candles, labels and indicators. The hardware layer remains invalidated by changes to data, geometry or style. The trace average for `Recomposer:recompose` fell from 0.92 to 0.74 ms and for `AndroidOwner:draw` from 0.58 to 0.46 ms. Text measurement stayed nearly flat at 0.35–0.36 ms and layout remained about 1.3 ms. RenderThread drawing averaged 2.10 ms before and 2.02 ms after. The integrated P99 did not improve. These repeated timings do not establish that the Canvas renderer dominates the tail. A new GPU renderer is therefore unqualified by the evidence. [Before trace](../target/chart-elite/physical/crosshair-baseline-attribution.log) · [After trace](../target/chart-elite/physical/crosshair-optimized-attribution.log)

## Initialization, resources and bridge attribution

| Static retained candles | Parity ready | TradingView ready | Parity app PSS | TradingView app PSS |
| ---: | ---: | ---: | ---: | ---: |
| 1,000 | 45.23 ms | 404.48 ms | 46.57 MiB | 139.89 MiB |
| 100,000 | 90.45 ms | 1,369.77 ms | 73.02 MiB | 187.06 MiB |

Ready measures from Activity initialization to the native draw or the official wrapper's readback followed by its visual-state barrier. Process launch is captured separately. Quiescent five-second static intervals produced no timed redraws. PSS is a process snapshot after the trial, and the static TradingView application PSS excludes its separately hosted renderer. [Initial physical matrix](../target/chart-elite/physical/matrix/summary.json)

The separate traced 10K/100-s workload consumed 8.13 CPU-seconds in Parity over the five-second timing window. The TradingView variant consumed 5.89 CPU-seconds in the host and 10.29 in its newly created Chromium renderer. These sums include all scheduled threads in the named processes and exclude device-wide compositor, kernel and unrelated processes. Snapshot PSS was 202.88 MiB for Parity, and 191.15 MiB in the TradingView host plus 178.82 MiB in the renderer. The traced 10K plots recorded six and 16 late app-layer presentations, respectively. Their traces are diagnostic and carry separate tracing effects. [Parity scheduler SQL](../target/chart-elite/physical/attribution/5-10000-100-mixed-parity/attribution.csv) · [TradingView scheduler SQL](../target/chart-elite/physical/attribution/5-10000-100-mixed-tradingview/attribution.csv)

In the initial untraced physical 1K/100-s case, the TradingView WebView no-op callback had a 0.19 ms median, the real range readback following applied updates took 3.90 ms median, and its dispatch-to-visual-state-barrier sample took 12.16 ms median. Parity's draw-observed dispatch sample was 2.33 ms median. These endpoints differ and should be interpreted separately. During the traced 10K case, the no-op median stayed at 0.16 ms, while only six timed bridge readbacks completed, with a 3.19 s maximum. The trace and page insertion increased queue pressure. Renderer-process CPU includes JavaScript, Canvas and Chromium infrastructure. This benchmark does not isolate individual JavaScript draw calls. [1K bridge samples](../target/chart-elite/physical/matrix/3-1000-100-mixed-tradingview/result.json) · [10K trace samples](../target/chart-elite/physical/attribution/5-10000-100-mixed-tradingview/result.json)

## Matched physical release results

The final mixed runs used the same 70–94 candle viewport trajectory, below Parity's native display-binning threshold for the phone's measured plot width and density. This controls visible candle counts while the widgets keep their own axes, strokes and label placement. The earlier 70–102 candle runs are preserved as a separate set that exercised Parity's display binning at the widest spans. The fixed crosshair-only case was already below that threshold. Both APK modes reported 120.000 Hz and compositor snapshots confirmed 120 Hz during the physical workloads. End-of-run battery temperatures in the final mixed cases were 37.3–38.8 °C, with Android thermal severity 0–1. No global refresh or thermal setting was changed. [Final mixed runs](../target/chart-elite/physical/equivalent/summary.json) · [Initial physical matrix](../target/chart-elite/physical/matrix/summary.json)

| Workload | Parity P50 / P95 / P99 / max (ms) | TradingView P50 / P95 / P99 / max (ms) | Parity missed / sampled | TradingView missed / sampled |
| --- | ---: | ---: | ---: | ---: |
| 1K, crosshair only | 7.52 / 11.77 / 13.98 / 28.67 | 8.01 / 11.47 / 14.01 / 31.69 | 61 / 477 | 9 / 590 |
| 1K, 10/s mixed | 5.88 / 7.30 / 9.39 / 36.13 | 10.77 / 18.01 / 25.72 / 40.70 | 2 / 597 | 11 / 593 |
| 1K, 100/s mixed | 8.19 / 11.68 / 13.37 / 23.94 | 10.67 / 15.66 / 19.18 / 33.18 | 2 / 600 | 10 / 594 |
| 1K, 1,000/s mixed | 9.59 / 12.06 / 13.45 / 27.48 | 10.14 / 14.10 / 19.88 / 28.77 | 1 / 599 | 4 / 599 |
| 10K, 100/s mixed | 8.14 / 11.88 / 14.17 / 29.93 | 8.88 / 12.95 / 17.53 / 135.45 | 1 / 599 | 80 / 435 |
| 100K, 100/s mixed | 11.77 / 16.45 / 21.07 / 26.32 | Partial 12.75 / 24.03 / 31.28 / 1,039.16 | 6 / 595 | Partial 88 / 344 |

These deadline counts use Android's FrameMetrics deadline, which can allow pipelining across refresh intervals. In the final 1K/100-s trial, 292 of 600 Parity samples and 498 of 594 TradingView samples exceeded an 8.33 ms frame-work interval. In the 10K trial the counts were 269 of 599 and 309 of 435. A 120 Hz mode and approximately 600 callbacks in five seconds establish bounded output cadence for those runs. A sustained 8.33 ms budget, physical touch-to-photon and long thermal stability remain open. The native crosshair skips frames when the snapped candle remains unchanged. The TradingView driver sends repeated crosshair commands, which contributes to its larger sample count in that case. [Raw frame timings](../target/chart-elite/physical/equivalent/)

All final 1K and 10K mixed runs applied every offered same-interval edit in the shared exact model and verified the displayed tail. The 1,000/s case offered 5,000 edits. Parity bundled those into 599 publications and TradingView into 598. TradingView readbacks verified the first and last candlesticks, tail volume and both indicators in its completed final mixed trials. The 10K page insertion's synchronous application dispatch took 2.19 ms with Parity and 124.06 ms with the wrapper. The latter includes Java-side serialization and enqueueing across four series. GPU duration P99 in that trial was 1.56 and 3.46 ms, respectively. ART allocated about 192 and 223 MiB in five seconds with seven and ten collections. Chromium's native allocator and V8 collections lie outside those ART measurements. [Parity 10K](../target/chart-elite/physical/equivalent/5-10000-100-mixed-parity/result.json) · [TradingView 10K](../target/chart-elite/physical/equivalent/5-10000-100-mixed-tradingview/result.json)

The 100K mixed TradingView run twice failed to return the final readback within the harness window. The last run completed all 500 source updates in the shared model and submitted the page. Its page dispatch consumed 1.026 s and a late bridge readback took 55.42 s. Graphics frame statistics cover only the partial delivery. The supplied logs show a backlog through the wrapper and WebView path and establish no fatal renderer crash or vendor-core diagnosis. Parity completed the 100K scope. Its 31 garbage collections and about 1.52 GiB of ART allocation over five seconds show that the current full-series overlay preparation remains unsuitable for sustained large live windows. Android production fixture retention still uses its previous bounded cache. [First partial run](../target/chart-elite/physical/matrix/7-100000-100-mixed-tradingview/result.json) · [Final partial run](../target/chart-elite/physical/equivalent/7-100000-100-mixed-tradingview/trial.log) · [Parity 100K](../target/chart-elite/physical/equivalent/7-100000-100-mixed-parity/result.json)

## Recommendation and regression boundary

Retain Parity's Compose Canvas as the renderer for the current application. It is competitive with the official TradingView Android integration on these device workloads and delivered more consistent page insertion and completion. Its warm integrated crosshair P99 still spans roughly 15 ms on the phone. Canvas draw and GPU timing provide no evidence that an OpenGL ES, Vulkan or wgpu rewrite would address the dominant stalls. Full-range production precision, crosshair and legend synchronization across a WebView bridge, screen-reader behavior, extrapolation to other devices and long sessions remain open for any alternative. The measured data keep the rendering boundary replaceable. No permanent external dependency or renderer approval is implied.

The Assignment 2 checkpoint is `f013213`. Locked Android release/debug builds, lint, eight JVM tests and three fixture instrumentation cases passed. Sixty-four original reference hashes, six additional migration blobs and seven Phase 3R archive hashes matched. The isolated chart fixture and owned emulator were stopped. Trial state and raw data are under `target/chart-elite/`. Assignment 3 remains separately scoped. [Checkpoint](../target/chart-elite/checkpoint.json) · [Integrity](../target/chart-elite/integrity.json) · [Regression build](../target/chart-elite/parity-closeout-build.log) · [Fixture instrumentation](../target/chart-elite/regression-device.log)
