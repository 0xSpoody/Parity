# Android chart-host probe

An isolated synthetic comparison for the Phase 5 decision package. The APK has no Internet permission, no service client, and no trading flows. Both hosts use the same hardware-accelerated native Canvas drawing function. Compose Canvas drives it by draw-phase state reads and a custom View by invalidation. The recorded draw-call count means calls into the shared chart function. It does not count GPU driver commands. This is a debug smoke test and a pacing investigation. [Evaluation and limits](../../docs/PHASE_5_CHART_EVALUATION.md)

From the repository root, set `ANDROID_HOME` and `JAVA_HOME` to the installed SDK and a Gradle-compatible JDK. The recorded build used Gradle 9.5.0 and AGP 9.3.1 with the API 37 SDK. All resolved source dependencies were already locally cached for the offline run.

```powershell
gradle -p experiments/android-chart --offline --no-daemon assembleDebug
python experiments/android-chart/run-probe.py --serial emulator-5570 --stride 1 `
  --apk experiments/android-chart/build/outputs/apk/debug/parity-chart-probe-debug.apk `
  --output target/phase-5-entry/probe
python experiments/android-chart/run-probe.py --serial emulator-5570 --stride 2 `
  --apk experiments/android-chart/build/outputs/apk/debug/parity-chart-probe-debug.apk `
  --output target/phase-5-entry/probe-paced
```

Use a disposable accelerated emulator, explicitly selected by serial, with no personal account. `stride=1` offers an update every emulator vsync and `stride=2` every other. The script records process frame metrics, one post-run memory snapshot per cell and static screenshots for the same chart and viewport. It restarts only the fixture activity between runs. To compare the reported screenshots, compare decoded pixels in the chart region and exclude system bars. Keep host timings, failed attempts and actual completion counts alongside the samples. Remove the fixture from the disposable emulator or shut it down after the run.
