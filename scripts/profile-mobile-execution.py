"""Exercise native trading, navigation and recovery on the explicitly selected fixture phone."""
import argparse
import json
from pathlib import Path
import re
import runpy
import subprocess
from time import monotonic, sleep
import xml.etree.ElementTree as ET

frame_summary = runpy.run_path(str(Path(__file__).with_name("profile-mobile-charts.py")))["frames"]
APP = "dev.parity.mobile.fixture"
COMPONENT = APP + "/dev.parity.mobile.MainActivity"
XML = "/data/local/tmp/parity-execution-ui.xml"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serial", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--no-faults", action="store_true")
    recovery = parser.add_mutually_exclusive_group()
    recovery.add_argument("--watchlists", action="store_true")
    recovery.add_argument("--chart-snapshot", action="store_true")
    recovery.add_argument("--resume-after-placement", action="store_true")
    recovery.add_argument("--resume-after-sell", action="store_true")
    recovery.add_argument("--resume-order-details", action="store_true")
    recovery.add_argument("--resume-cancel-details", action="store_true")
    args = parser.parse_args()
    output = args.output
    output.mkdir(parents=True, exist_ok=True)

    def adb(*cmd, timeout=25):
        return subprocess.check_output(["adb", "-s", args.serial, *cmd], timeout=timeout)

    def shell(*cmd, timeout=25):
        return adb("shell", *cmd, timeout=timeout).decode(errors="replace")

    def save(name, value):
        (output / name).write_text(value, encoding="utf-8")

    def ui():
        shell("uiautomator", "dump", XML)
        return ET.fromstring(adb("exec-out", "cat", XML))

    def node(text, *, contains=False, editable=False, seconds=19):
        until = monotonic() + seconds
        while monotonic() < until:
            doc = ui()
            for item in doc.iter("node"):
                this = (item.get("text", ""), item.get("content-desc", ""))
                if editable and item.get("class") != "android.widget.EditText":
                    continue
                if any((text in field if contains else text == field) for field in this):
                    return item
        ET.ElementTree(doc).write(output / "last-ui.xml", encoding="utf-8")
        raise RuntimeError("Missing UI element " + text)

    def tap(thing):
        x1,y1,x2,y2 = map(int,re.findall(r"\d+", thing.attrib["bounds"]))
        shell("input", "tap", str((x1+x2)//2), str((y1+y2)//2))

    def click(text, **opts):
        tap(node(text, **opts))

    def screen(name):
        (output / (name + ".png")).write_bytes(adb("exec-out", "screencap", "-p"))

    def cancel_and_switch():
        node("Order details")
        shell("input", "swipe", "500", "1570", "500", "750", "470")
        click("Cancel order")
        click("Submit cancellation")
        click("Other")
        node("Cancelled", contains=True)
        screen("08-cancellation")
        click("Account B")
        click("Open")
        node("No orders")
        screen("09-separated-account")

    def launch(stop=False):
        cmd = ["am", "start", "-W", "-n", COMPONENT, "--ez", "fixtureProfile", "true"]
        if stop:
            cmd.insert(3, "-S")
        return shell(*cmd)

    def gesture_sample(name, gestures, traced=False):
        shell("dumpsys", "gfxinfo", APP, "reset")
        remote = "/data/misc/perfetto-traces/parity-execution-" + name + ".pftrace"
        trace = None
        if traced:
            config = f'''buffers {{ size_kb: 24576 fill_policy: RING_BUFFER }}
duration_ms: 8800
data_sources {{ config {{ name: "android.surfaceflinger.frametimeline" }} }}
data_sources {{ config {{ name: "linux.process_stats" process_stats_config {{ scan_all_processes_on_start: true }} }} }}
data_sources {{ config {{ name: "linux.ftrace" ftrace_config {{
  ftrace_events: "sched/sched_switch" ftrace_events: "sched/sched_waking"
  atrace_categories: "gfx" atrace_categories: "view" atrace_apps: "{APP}" }} }} }}
'''
            trace = subprocess.Popen(["adb", "-s", args.serial, "shell", "perfetto", "--txt", "-c", "-", "-o", remote],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            trace.stdin.write(config.encode())
            trace.stdin.close()
            sleep(.4)
        try:
            clock = monotonic()
            shell("; ".join(gestures), timeout=20)
            capture = shell("dumpsys", "gfxinfo", APP, "framestats")
            save(name + "-gfxinfo.txt", capture)
            report = frame_summary(capture)
            report["workload_wall_seconds"] = round(monotonic() - clock, 3)
            save(name + ".json", json.dumps(report, indent=2))
        finally:
            if trace:
                trace.wait(timeout=12)
                (output / (name + "-perfetto.log")).write_bytes(trace.stdout.read())
                if trace.returncode == 0:
                    adb("pull", remote, str(output / (name + ".pftrace")))
                    shell("rm", remote)

    for svc in ("display", "thermalservice", "battery"):
        save(svc + "-start.txt", shell("dumpsys", svc))
    if any((args.resume_after_placement, args.resume_after_sell, args.resume_order_details, args.resume_cancel_details)):
        windows = shell("dumpsys", "window")
        if not any("mCurrentFocus" in line and APP + "/" in line for line in windows.splitlines()):
            raise RuntimeError("The release fixture must be in the foreground to resume")
    try:
        if args.chart_snapshot:
            save("launch.txt", launch(True))
            node("Live fixture")
            click("Orders")
            click("Account B")
            node("Exchange accepted", contains=True)
            click("Discover")
            click("Search by symbol or name")
            shell("input", "text", "currency-option")
            shell("input", "keyevent", "4")
            click("SYN-CURRENCY-OPTION")
            node("Sell 0.5 / Exchange accepted")
            shell("input", "swipe", "400", "1900", "400", "780", "450")
            shell("input", "swipe", "75", "1550", "75", "1030", "440")
            node("Financial chart")
            click("Latest")
            screen("11-chart-latest-order")
            return
        if args.watchlists:
            save("launch.txt", launch(True))
            node("Live fixture")
            click("Watchlists")
            click("New watchlist")
            name = "Assignment 3"
            click("Watchlist name")
            shell("input", "text", "Assignment%s3")
            shell("input", "keyevent", "4")
            click("Create")
            node(name)
            click("Discover")
            node("Synthetic instruments across venues")
            count = 0
            for attempt in range(19):
                mark = next((item for item in ui().iter("node")
                             if item.get("content-desc", "").startswith("Add SYN-")), None)
                if mark is None:
                    shell("input", "swipe", "490", "1900", "490", "890", "330")
                else:
                    tap(mark)
                    count += 1
                    if count == 10:
                        break
            if count < 6:
                raise RuntimeError(f"Only {count} unique watchlist rows pinned")
            click("Watchlists")
            node(f"{count} listings in {name}")
            screen("10-watchlist")
            scroll = ["input swipe 490 1850 490 770 450", "input swipe 490 770 490 1850 450"]*6
            gesture_sample("watchlist", scroll)
            if args.trace:
                gesture_sample("watchlist-traced", scroll, traced=True)
            panels = ["Discover", "Watchlists", "Orders", "Settings", "Watchlists"]
            taps = []
            for panel in panels:
                x1,y1,x2,y2 = map(int,re.findall(r"\d+",node(panel).get("bounds")))
                taps.append(f"input tap {(x1+x2)//2} {(y1+y2)//2}; sleep 0.5")
            gesture_sample("navigation", taps*2)
            if args.trace:
                gesture_sample("navigation-traced", taps*2, traced=True)
            save("final-memory.txt", shell("dumpsys", "meminfo", APP))
            print(f"PASS physical release navigation, quote watchlist and {count} listings")
            return
        if args.resume_cancel_details:
            cancel_and_switch()
            print("PASS release Android cancellation and account switch")
            return
        if not (args.resume_after_placement or args.resume_after_sell or args.resume_order_details):
            save("launch.txt", launch(True))
            node("Live fixture")
            click("Orders")
            click("Account A")
            node("No orders")
            screen("01-orders")
            click("Discover")
            click("Search by symbol or name")
            shell("input", "text", "currency-option")
            shell("input", "keyevent", "4")
            click("SYN-CURRENCY-OPTION")
            node("Chart")
            click("Buy")
            click("Product / Select")
            click("Carry")
            click("Quantity")
            shell("input", "text", "1.0")
            shell("input", "keyevent", "4")
            click("Limit price")
            shell("input", "text", "1.995")
            shell("input", "keyevent", "4")
            screen("02-exact-ticket")
            click("Submit synthetic order")
            node("Exchange accepted", contains=True)
            screen("03-placement")
            click("Positions and funds")
        elif args.resume_after_placement:
            print("Continuing the same accepted order on the expanded instrument screen")
        if not (args.resume_after_sell or args.resume_order_details):
            shell("input", "swipe", "72", "1930", "72", "1220", "380")
            node("Available funds", contains=True)
            screen("04-broker-funds")
            shell("input", "swipe", "72", "820", "72", "1620", "420")
            click("Hide balances")
            click("Sell")
            click("Product / Select")
            click("Carry")
            click("Quantity")
            shell("input", "text", "0.5")
            shell("input", "keyevent", "4")
            click("Limit price")
            shell("input", "text", "10.045")
            shell("input", "keyevent", "4")
            click("Submit synthetic order")
        if not args.resume_order_details:
            node("Sell 0.5 / Exchange accepted")
            shell("input", "swipe", "400", "1900", "400", "730", "450")
            shell("input", "swipe", "75", "1550", "75", "1020", "440")
            chart = node("Financial chart")
            x1,y1,x2,y2 = map(int,re.findall(r"\d+",chart.get("bounds")))
            yc = (y1+y2)//2
            a,b = x1+(x2-x1)//5,x1+4*(x2-x1)//5
            pan = [f"input swipe {a} {yc} {b} {yc} 500", f"input swipe {b} {yc} {a} {yc} 500"]*6
            gesture_sample("chart-orders", pan)
            if args.trace:
                gesture_sample("chart-orders-traced", pan, traced=True)
            screen("05-trading-chart")
            click("Orders")
            click("Buy 1.0 / Limit")
            screen("06-details")
        shell("input", "swipe", "500", "1570", "500", "780", "380")
        click("Amend")
        click("Limit price")
        shell("input", "keycombination", "113", "29")
        shell("input", "text", "2.010")
        shell("input", "keyevent", "4")
        click("Submit amendment")
        node("Partially filled", contains=True)
        if not args.no_faults:
            # Lose only the fixture routing during partial fill. The independent broker keeps running.
            adb("reverse", "tcp:8790", "tcp:1")
            adb("reverse", "tcp:8791", "tcp:1")
            try:
                shell("input", "keyevent", "KEYCODE_HOME")
                sleep(9.5)
                save("relaunch-offline.txt", launch(True))
            finally:
                adb("reverse", "tcp:8790", "tcp:8790")
                adb("reverse", "tcp:8791", "tcp:8791")
        click("Orders")
        click("Completed")
        click("Fully filled", contains=True)
        node("0.5 at 2.000", contains=True)
        screen("07-recovered-fills")
        click("Close")
        click("Open")
        click("Sell 0.5 / Limit")
        cancel_and_switch()
        save("final-memory.txt", shell("dumpsys", "meminfo", APP))
        print("PASS release Android ticket, venue acknowledgement, amendment, partial and exact final fills, account switch")
        if not args.no_faults:
            print("PASS release Android USB fixture interruption, background, process restart and final fills recovery")
    except Exception:
        screen("failure")
        ET.ElementTree(ui()).write(output / "failure.xml", encoding="utf-8")
        raise
    finally:
        save("app-log.txt", adb("logcat", "-d", "-s", "ParityFixturePerf:I").decode(errors="replace"))
        for svc in ("display", "thermalservice", "battery"):
            save(svc + "-end.txt", shell("dumpsys", svc))


if __name__ == "__main__":
    main()
