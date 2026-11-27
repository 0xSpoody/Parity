"""Run matching Parity chart gestures on two native render hosts."""
import argparse
import csv
import io
import json
from math import ceil
from pathlib import Path
import re
import subprocess
from time import monotonic, sleep
import xml.etree.ElementTree as ET

APP = "dev.parity.mobile.fixture"
COMPONENT = APP + "/dev.parity.mobile.MainActivity"


def summarize(values):
    samples = sorted(values)
    if not samples:
        return None
    rank = lambda p: round(samples[max(0, ceil(len(samples) * p) - 1)], 3)
    return {"n": len(samples), "p50": rank(.50), "p95": rank(.95), "p99": rank(.99), "max": rank(1)}


def frames(data):
    longest = max((b.strip() for b in data.split("---PROFILEDATA---") if b.strip().startswith("Flags,")),
                  key=len, default="")
    rows = list(csv.DictReader(io.StringIO(longest))) if longest else []
    records = [r for r in rows if r["Flags"] == "0"]
    def value(row, name):
        return int(row.get(name) or 0)
    def valid(n):
        return 0 < n < 9_223_372_036_854_775_807
    def difference(stop, start):
        return [(s - a) / 1e6 for r in records
                if valid(s := value(r, stop)) and valid(a := value(r, start)) and s >= a]
    deadline = [value(r, "FrameCompleted") <= value(r, "FrameDeadline") for r in records
                if valid(value(r, "FrameCompleted")) and valid(value(r, "FrameDeadline"))]
    return dict(recorded_rows=len(rows), zero_flag_rows=len(records),
                frame_ms=summarize(difference("FrameCompleted", "IntendedVsync")),
                estimated_cpu_path_ms=summarize(difference("SwapBuffers", "DrawStart")),
                queue_to_gpu_complete_ms=summarize(difference("GpuCompleted", "SwapBuffers")),
                start_schedule_ms=summarize(difference("Vsync", "IntendedVsync")),
                present_from_vsync_ms=summarize(difference("DisplayPresentTime", "IntendedVsync")),
                missed_deadline=sum(not d for d in deadline), deadlines_observed=len(deadline))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serial", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--extended", action="store_true", help="capture live idle, crosshair and FrameTimeline evidence after ABBA")
    parser.add_argument("--warm-pages", type=int, choices=range(0, 4), default=2,
                        help="load earlier pages before timing both renderers")
    parser.add_argument("--recover", action="store_true", help="temporarily interrupt the fixture WSS reverse mapping")
    parser.add_argument("--recovery-only", action="store_true", help="skip frame trials and exercise stale/resume")
    parser.add_argument("--crosshair-split", action="store_true", help="repeat a single crosshair workload with and without tracing")
    args = parser.parse_args()
    out = args.output
    out.mkdir(parents=True, exist_ok=True)

    def adb(*command, timeout=25):
        return subprocess.check_output(["adb", "-s", args.serial, *command], timeout=timeout)

    def shell(*command, timeout=25):
        return adb("shell", *command, timeout=timeout).decode(errors="replace")

    def ui():
        shell("uiautomator", "dump", "/data/local/tmp/parity-chart.xml")
        return ET.fromstring(adb("exec-out", "cat", "/data/local/tmp/parity-chart.xml"))

    def find(label, seconds=18):
        end = monotonic() + seconds
        while monotonic() < end:
            nodes = ui().iter("node")
            for node in nodes:
                if label in (node.attrib.get("text"), node.attrib.get("content-desc")):
                    return tuple(map(int, re.findall(r"\d+", node.attrib["bounds"])))
            sleep(.2)
        raise RuntimeError("UI did not expose " + label)

    def tap(position):
        x1, y1, x2, y2 = position
        shell("input", "tap", str((x1 + x2) // 2), str((y1 + y2) // 2))

    def click(label):
        tap(find(label))

    def snapshot(name):
        (out / (name + ".png")).write_bytes(adb("exec-out", "screencap", "-p"))

    def recovery():
        shell("input", "keyevent", "KEYCODE_HOME")
        sleep(.8)
        adb("reverse", "tcp:8790", "tcp:1")
        try:
            shell("am", "start", "-W", "-a", "android.intent.action.MAIN", "-c", "android.intent.category.LAUNCHER",
                  "-f", "0x30000000", "-n", COMPONENT)
            find("Live data stale")
            snapshot("chart-stale")
        except RuntimeError:
            snapshot("recovery-failed")
            ET.ElementTree(ui()).write(out / "recovery-failed-ui.xml", encoding="utf-8")
            raise
        finally:
            adb("reverse", "tcp:8790", "tcp:8790")
        started = monotonic()
        find("Synthetic trades")
        snapshot("chart-recovered")
        (out / "recovery.json").write_text(json.dumps({"recovery_observed_s": monotonic() - started}, indent=2) + "\n",
                                           encoding="utf-8")

    (out / "device.txt").write_text(
        shell("getprop", "ro.product.model") + shell("getprop", "ro.build.version.release") +
        shell("wm", "size") + shell("wm", "density") + shell("dumpsys", "display"), encoding="utf-8")
    shell("am", "start", "-W", "-S", "-a", "android.intent.action.MAIN", "-c", "android.intent.category.LAUNCHER",
          "-n", COMPONENT)
    find("Live fixture")
    click("Search by symbol or name")
    shell("input", "text", "currency-option")
    shell("input", "keyevent", "4")
    click("SYN-CURRENCY-OPTION")
    find("Financial chart")
    if args.crosshair_split:
        size = shell("wm", "size")
        display_height = int(re.findall(r"\d+x(\d+)", size)[-1])
        shell("input", "swipe", "65", str(int(display_height * .80)), "65", str(int(display_height * .36)), "470")
    else:
        shell("input", "swipe", "55", "1650", "55", "1160", "350")
    clip = find("Financial chart")
    x1, y1, x2, y2 = clip
    height = y2 - y1
    width = x2 - x1
    assert height > 300 and width > 500, clip

    if args.recovery_only:
        recovery()
        return

    for _ in range(args.warm_pages):
        click("Load older")
        sleep(.4)

    if args.crosshair_split:
        volume = find("Volume")
        chips_y = (volume[1] + volume[3]) // 2
        shell("input", "swipe", str(x2 - min(145, width // 5)), str(chips_y), str(x1 + 110), str(chips_y), "430")
        click("SMA 9")
        click("EMA 9")
        click("Crosshair")
        x = x1 + int(width * .20)
        to_x = x1 + int(width * .68)
        y = y1 + int(height * .45)
        gestures = [f"input swipe {a} {b} {c} {b} 400" for a, b, c in [(x, y, to_x), (to_x, y, x)] * 6]
        report = {}
        for label, traced in [("a1", False), ("b1", True), ("b2", True), ("a2", False)]:
            remote = f"/data/misc/perfetto-traces/parity-crosshair-{label}.pftrace"
            tracing = None
            if traced:
                config = f'''buffers {{ size_kb: 16384 fill_policy: RING_BUFFER }}
duration_ms: 8500
data_sources {{ config {{ name: "android.surfaceflinger.frametimeline" }} }}
data_sources {{ config {{ name: "linux.ftrace" ftrace_config {{
    ftrace_events: "sched/sched_switch" ftrace_events: "sched/sched_waking"
    atrace_categories: "gfx" atrace_categories: "view" atrace_categories: "input"
    atrace_apps: "{APP}" }} }} }}
'''
                tracing = subprocess.Popen(["adb", "-s", args.serial, "shell", "perfetto", "--txt", "-c", "-", "-o", remote],
                                           stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                tracing.stdin.write(config.encode())
                tracing.stdin.close()
            try:
                sleep(.5)
                shell("dumpsys", "gfxinfo", APP, "reset")
                started = monotonic()
                shell("sh", "-c", "'" + "; ".join(gestures) + "'", timeout=40)
                elapsed = monotonic() - started
                sleep(.25)
                gfx = shell("dumpsys", "gfxinfo", APP, "framestats")
                (out / f"{label}-framestats.txt").write_text(gfx, encoding="utf-8")
                report[label] = dict(traced=traced, duration_s=elapsed, **frames(gfx))
                (out / "summary.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
                if tracing:
                    tracing.wait(timeout=12)
                    (out / f"{label}-perfetto.log").write_bytes(tracing.stdout.read())
                    if tracing.returncode != 0:
                        raise RuntimeError(f"Perfetto failed in {label}")
                    adb("pull", remote, str(out / f"{label}.pftrace"))
                    shell("rm", remote)
            finally:
                if tracing and tracing.poll() is None:
                    tracing.kill()
                    tracing.wait(timeout=5)
        snapshot("crosshair")
        return

    snapshot("candlestick")
    click("Line")
    snapshot("line")
    click("Area")
    snapshot("area")
    click("Candle")
    click("Crosshair")
    tap((x1 + width // 2, y1 + height // 2, x1 + width // 2, y1 + height // 2))
    snapshot("crosshair")
    click("Pan")
    reports = {}
    current = "Canvas"
    for name, host in (("a1", "Canvas"), ("b1", "View"), ("b2", "View"), ("a2", "Canvas")):
        if current != host:
            click(current)
            current = host
            find(host)
        click("Latest")
        sleep(.4)
        # One identical series of native horizontal swipes per trial. This uses
        # Android input injection and does not measure human touch-to-present.
        y = y1 + int(height * .45)
        left = x1 + int(width * .19)
        right = x1 + int(width * .68)
        shell("dumpsys", "gfxinfo", APP, "reset")
        started = monotonic()
        commands = []
        for _ in range(6):
            commands.extend((f"input swipe {right} {y} {left} {y} 440", f"input swipe {left} {y} {right} {y} 440"))
        shell("sh", "-c", "'" + "; ".join(commands) + "'", timeout=40)
        sleep(.25)
        duration = monotonic() - started
        gfx = shell("dumpsys", "gfxinfo", APP, "framestats")
        (out / f"{name}-framestats.txt").write_text(gfx, encoding="utf-8")
        (out / f"{name}-memory.txt").write_text(shell("dumpsys", "meminfo", APP), encoding="utf-8")
        reports[name] = dict(host=host, duration_s=round(duration, 3), **frames(gfx))
        snapshot(name)
        (out / "summary.json").write_text(json.dumps(reports, indent=2) + "\n", encoding="utf-8")
    if args.extended:
        click("SMA 9")
        click("Latest")
        shell("input", "swipe", str(x2 - 25), str(y1 - 47), str(x1 + 100), str(y1 - 47), "430")
        click("EMA 9")
        snapshot("overlays")
        (out / "idle-start-memory.txt").write_text(shell("dumpsys", "meminfo", APP), encoding="utf-8")
        shell("dumpsys", "gfxinfo", APP, "reset")
        sleep(75)
        idle = shell("dumpsys", "gfxinfo", APP, "framestats")
        (out / "idle-live-framestats.txt").write_text(idle, encoding="utf-8")
        (out / "idle-end-memory.txt").write_text(shell("dumpsys", "meminfo", APP), encoding="utf-8")
        (out / "idle-live.json").write_text(json.dumps(frames(idle), indent=2) + "\n", encoding="utf-8")

        click("Crosshair")
        remote = "/data/misc/perfetto-traces/parity-assignment-2.pftrace"
        trace = subprocess.Popen(["adb", "-s", args.serial, "shell", "perfetto", "--txt", "-c", "-", "-o", remote],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        trace.stdin.write(('buffers { size_kb: 16384 fill_policy: RING_BUFFER }\n'
            'duration_ms: 9000\n'
            'data_sources { config { name: "android.surfaceflinger.frametimeline" } }\n'
            'data_sources { config { name: "linux.ftrace" ftrace_config { '
            'ftrace_events: "sched/sched_switch" ftrace_events: "sched/sched_waking" '
            'atrace_categories: "gfx" atrace_categories: "view" atrace_categories: "input" '
            f'atrace_apps: "{APP}" }} }} }}\n').encode())
        trace.stdin.close()
        try:
            sleep(1)
            shell("dumpsys", "gfxinfo", APP, "reset")
            for _ in range(3):
                shell("input", "swipe", str(left), str(y), str(right), str(y), "490")
                shell("input", "swipe", str(right), str(y), str(left), str(y), "490")
            snapshot("moving-crosshair")
            report = shell("dumpsys", "gfxinfo", APP, "framestats")
            (out / "crosshair-framestats.txt").write_text(report, encoding="utf-8")
            (out / "crosshair.json").write_text(json.dumps(frames(report), indent=2) + "\n", encoding="utf-8")
            trace.wait(timeout=15)
            (out / "perfetto.log").write_bytes(trace.stdout.read())
            if trace.returncode == 0:
                adb("pull", remote, str(out / "crosshair.pftrace"))
                shell("rm", remote)
        finally:
            if trace.poll() is None:
                trace.kill()
                trace.wait(timeout=5)
    if args.recover:
        recovery()
    (out / "logcat.txt").write_bytes(adb("logcat", "-d", "-s", "ParityFixturePerf", "AndroidRuntime", "art"))


if __name__ == "__main__":
    main()
