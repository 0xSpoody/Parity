"""Run isolated release chart workloads on an explicitly selected Android device."""
import argparse
import json
from math import ceil
from pathlib import Path
import re
import subprocess
from time import monotonic, sleep

APP = "dev.parity.chartelite"
ACTIVITY = APP + "/.EliteActivity"
TAG = "ParityElite"
MATRIX = [(1000, 0, "static"), (1000, 0, "crosshair"), (1000, 10, "mixed"),
          (1000, 100, "mixed"), (1000, 1000, "mixed"), (10000, 100, "mixed"),
          (100000, 0, "static"), (100000, 100, "mixed")]


def summarize(samples):
    values = sorted(samples)
    if not values:
        return None
    def get(p):
        return round(values[ceil(p * len(values)) - 1], 3)
    return dict(n=len(values), p50=get(.50), p95=get(.95), p99=get(.99), max=get(1))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serial", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--case", type=int, action="append", choices=range(len(MATRIX)))
    parser.add_argument("--engine", choices=("parity", "tradingview"))
    parser.add_argument("--refresh", type=int, default=0, help="request a supported display mode; zero keeps the platform default")
    parser.add_argument("--duration", type=int, default=5000, help="measured workload duration in milliseconds")
    parser.add_argument("--order-markers", action="store_true", help="draw three fixed synthetic trading markers with Parity")
    parser.add_argument("--trace", action="store_true", help="capture scheduler and FrameTimeline evidence for a separate attribution run")
    args = parser.parse_args()
    if args.refresh < 0:
        parser.error("refresh must be zero or a positive rate")
    if args.order_markers and args.engine != "parity":
        parser.error("order marker attribution uses the Parity renderer")
    if not 5000 <= args.duration <= 60000 or args.trace and args.duration != 5000:
        parser.error("duration must be 5000 to 60000 ms; scheduler tracing uses the 5000 ms capture")
    out = args.output
    out.mkdir(parents=True, exist_ok=True)

    def adb(*cmd, timeout=20):
        return subprocess.check_output(["adb", "-s", args.serial, *cmd], timeout=timeout)

    def shell(*cmd):
        return adb("shell", *cmd).decode(errors="replace")

    def save(path, content):
        path.write_text(content, encoding="utf-8")

    def device():
        keys = ["ro.product.model", "ro.build.version.release", "ro.build.version.sdk",
                "ro.soc.manufacturer", "ro.soc.model", "ro.product.cpu.abi"]
        return {prop: shell("getprop", prop).strip() for prop in keys}

    def status(folder, suffix):
        for service in ("thermalservice", "battery", "display"):
            block = shell("dumpsys", service)
            if service == "display":
                block = "\n".join(line for line in block.splitlines()
                                  if "renderFrameRate" in line or "mActiveMode" in line or "modeId=" in line)
            save(folder / f"{service}-{suffix}.txt", block)

    def web_processes():
        lines = shell("ps", "-A", "-o", "PID,NAME,ARGS").splitlines()
        return {int(line.split()[0]): line.strip() for line in lines
                if "sandboxed_process" in line and "webview" in line}

    def begin_trace(remote):
        config = f'''buffers {{ size_kb: 32768 fill_policy: RING_BUFFER }}
duration_ms: 11500
data_sources {{ config {{ name: "android.surfaceflinger.frametimeline" }} }}
data_sources {{ config {{ name: "linux.process_stats" process_stats_config {{ scan_all_processes_on_start: true }} }} }}
data_sources {{ config {{ name: "linux.ftrace" ftrace_config {{
    ftrace_events: "sched/sched_switch" ftrace_events: "sched/sched_waking"
    atrace_categories: "gfx" atrace_categories: "view" atrace_categories: "webview"
    atrace_apps: "{APP}" }} }} }}
'''
        profile = subprocess.Popen(["adb", "-s", args.serial, "shell", "perfetto", "--txt", "-c", "-", "-o", remote],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        profile.stdin.write(config.encode())
        profile.stdin.close()
        sleep(.4)
        return profile

    save(out / "device.json", json.dumps(device(), indent=2))
    save(out / "graphics.txt", "\n".join(line for line in shell("dumpsys", "SurfaceFlinger").splitlines()
                                          if "GLES:" in line or "RenderEngine" in line))
    save(out / "webview.txt", "\n".join(line for line in shell("dumpsys", "webviewupdate").splitlines()
                                         if "Current WebView package" in line))
    status(out, "start")
    matrix = args.case or ([3] if args.smoke else list(range(len(MATRIX))))
    summary = {}
    for position, case in enumerate(matrix):
        size, rate, work = MATRIX[case]
        engines = [args.engine] if args.engine else ["parity", "tradingview"]
        if position % 2:
            engines.reverse()
        for engine in engines:
            name = f"{case}-{size}-{rate}-{work}-{engine}"
            folder = out / name
            folder.mkdir(exist_ok=True)
            if (folder / "result.json").is_file():
                complete = json.loads((folder / "result.json").read_text(encoding="utf-8"))
                if (complete.get("verified") and complete.get("duration_ms", 5000) == args.duration
                        and complete.get("requested_hz") == args.refresh
                        and complete.get("order_markers", False) == args.order_markers):
                    summary[name] = complete
                    continue
            # These process-scoped controls do not clear application data or logs on the phone.
            before_web = web_processes() if engine == "tradingview" else {}
            remote_trace = f"/data/misc/perfetto-traces/parity-elite-{case}-{engine}.pftrace"
            tracing = begin_trace(remote_trace) if args.trace else None
            launched = shell("am", "start", "-W", "-S", "-n", ACTIVITY, "--es", "engine", engine,
                             "--ei", "rows", str(size), "--ei", "rate", str(rate), "--es", "work", work,
                             "--ei", "refresh", str(args.refresh), "--ei", "duration", str(args.duration),
                             "--ez", "order_markers", str(args.order_markers).lower())
            save(folder / "launch.txt", launched)
            pid = shell("pidof", APP).strip()
            save(folder / "pid.txt", pid)
            if not pid.isdigit():
                save(folder / "result.json", json.dumps({"verified": False, "failure": "no app PID"}, indent=2))
                summary[name] = {"verified": False, "failure": "no app PID"}
                continue
            deadline = monotonic() + args.duration / 1000 + (65 if size == 100000 else 25)
            lastlog = ""
            display_mid = None
            while monotonic() < deadline:
                lastlog = adb("logcat", "-d", "--pid=" + pid, "-s", f"{TAG}:V").decode(errors="replace")
                if "DONE," in lastlog:
                    break
                if "ERROR," in lastlog and "READY," not in lastlog:
                    break
                if "START," in lastlog and display_mid is None:
                    display_mid = "\n".join(line for line in shell("dumpsys", "display").splitlines()
                                            if "renderFrameRate" in line or "mActiveMode" in line)
                    save(folder / "display-in-workload.txt", display_mid)
                sleep(.7)
            save(folder / "trial.log", lastlog)
            save(folder / "gfxinfo.txt", shell("dumpsys", "gfxinfo", APP, "framestats"))
            save(folder / "memory.txt", shell("dumpsys", "meminfo", APP))
            if engine == "tradingview":
                candidates = web_processes()
                added = candidates.keys() - before_web.keys()
                save(folder / "renderer-candidates.txt", "\n".join(candidates.values()))
                save(folder / "renderer-started-pids.txt", "\n".join(map(str, sorted(added))))
                if len(added) == 1:
                    extra = next(iter(added))
                    save(folder / "renderer-memory-candidate.txt", shell("dumpsys", "meminfo", str(extra)))
            if tracing:
                try:
                    tracing.wait(timeout=14)
                    (folder / "perfetto.log").write_bytes(tracing.stdout.read())
                    if tracing.returncode == 0:
                        adb("pull", remote_trace, str(folder / "trial.pftrace"))
                        shell("rm", remote_trace)
                finally:
                    if tracing.poll() is None:
                        tracing.kill()
                        tracing.wait(timeout=5)
            cpu = shell("dumpsys", "cpuinfo")
            save(folder / "cpuinfo.txt", "\n".join(line for line in cpu.splitlines()
                                                    if APP in line or "sandboxed_process" in line or line.startswith("CPU usage")))
            status(folder, "end")
            if "DONE,1" in lastlog:
                (folder / "chart.png").write_bytes(adb("exec-out", "screencap", "-p"))
            lines = [line.rsplit(f"{TAG}: ", 1)[-1].split(",") for line in lastlog.splitlines() if f"{TAG}: " in line]
            data = {}
            for row in lines:
                data.setdefault(row[0], []).append(row[1:])
            fs = [list(map(int, row)) for row in data.get("FRAME", [])]
            result = dict(verified="DONE,1" in lastlog and not data.get("ERROR"), engine=engine,
                          retained=size, rate=rate, work=work, requested_hz=args.refresh, duration_ms=args.duration,
                          order_markers=args.order_markers,
                          actual_app_mode_hz=float(data["START"][-1][4]) if data.get("START") and data["START"][-1][4] != "null" else None,
                          frames=summarize([row[1]/1e6 for row in fs if row[1] >= 0]),
                          gpu=summarize([row[2]/1e6 for row in fs if row[2] >= 0]),
                          input_handling=summarize([row[4]/1e6 for row in fs if row[4] > 0]),
                          layout=summarize([row[5]/1e6 for row in fs if row[5] > 0]),
                          draw=summarize([row[6]/1e6 for row in fs if row[6] > 0]),
                          deadlines=sum(row[3] > 0 and row[1] > row[3] for row in fs),
                          eligible_deadlines=sum(row[3] > 0 for row in fs),
                          lost_frame_callbacks=sum(row[7] for row in fs),
                          init_ms=round(int(data["READY"][-1][0])/1e6, 3) if data.get("READY") else None,
                          offered=data.get("END", [None])[-1],
                          dispatch_ms=summarize([int(row[0])/1e6 for row in data.get("DISPATCH", []) if row[2] == "0"]),
                          page_ms=summarize([int(row[0])/1e6 for row in data.get("DISPATCH", []) if row[2] == "1"]),
                          ack_ms=summarize([int(row[0])/1e6 for row in data.get("ACK", [])]),
                          visible_ms=summarize([int(row[0])/1e6 for row in data.get("VISIBLE", [])]),
                          bridge_noop_ms=summarize([int(row[0])/1e6 for row in data.get("JS_NOOP", [])]),
                          art={key: int(value) for key, value in data.get("ART", [])}, errors=data.get("ERROR", []))
            if result["offered"] is not None:
                committed, target, merged, publications, close, remaining, *_ = map(int, result["offered"])
                expected = 0 if work != "mixed" else 128
                valid = committed == target and (work != "mixed" or remaining == size + expected)
                result["verified"] = result["verified"] and valid
                result["edit_counts"] = dict(offered=committed, target=target, coalesced=merged,
                                             bundled_publications=publications, last_close=close, retained=remaining)
            summary[name] = result
            save(folder / "result.json", json.dumps(result, indent=2))
            save(out / "summary.json", json.dumps(summary, indent=2))
            print(name, result["verified"], result["frames"], flush=True)
            sleep(1.5)
    status(out, "finish")


if __name__ == "__main__":
    main()
