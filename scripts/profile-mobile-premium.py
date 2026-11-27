"""Capture and exercise the premium Android fixture on an explicitly selected ADB device."""
import argparse
import json
from pathlib import Path
import re
import runpy
import subprocess
import time
import xml.etree.ElementTree as ET

APP = "dev.parity.mobile.fixture"
ACTIVITY = APP + "/dev.parity.mobile.MainActivity"
FRAME_STATS = runpy.run_path(str(Path(__file__).with_name("profile-mobile-charts.py")))["frames"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serial", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--resume", choices=("orders", "watchlist", "chart", "evidence", "matched"))
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--watchlist-name", default="Premium review")
    parser.add_argument("--legacy-navigation", action="store_true", help="use Assignment 3 labels for the matched control")
    args = parser.parse_args()
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    remote_xml = "/data/local/tmp/parity-premium-ui.xml"

    def adb(*command, timeout=26):
        return subprocess.check_output(["adb", "-s", args.serial, *command], timeout=timeout)

    def shell(*command, timeout=26):
        return adb("shell", *command, timeout=timeout).decode(errors="replace")

    def record(name, value):
        (out / name).write_text(value, encoding="utf-8")

    def tree():
        for _ in range(3):
            try:
                dump = subprocess.run(["adb", "-s", args.serial, "shell", "uiautomator", "dump", remote_xml],
                                      capture_output=True, text=True, timeout=12, check=True)
                if "dumped to" in dump.stdout:
                    return ET.fromstring(adb("exec-out", "cat", remote_xml))
            except (subprocess.SubprocessError, ET.ParseError):
                pass
            time.sleep(.25)
        raise RuntimeError("Android did not return an accessibility tree")

    def keys(node):
        return node.get("text", ""), node.get("content-desc", "")

    def node(text, contains=False, seconds=18, skip_editable=False):
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            doc = tree()
            for item in doc.iter("node"):
                if skip_editable and item.get("class") == "android.widget.EditText":
                    continue
                if any(text in k if contains else text == k for k in keys(item)):
                    return item
        ET.ElementTree(doc).write(out / "last-ui.xml", encoding="utf-8")
        raise RuntimeError("Missing accessible control: " + text)

    def box(item):
        return tuple(map(int, re.findall(r"\d+", item.get("bounds", ""))))

    def tap(item):
        x1,y1,x2,y2 = box(item)
        shell("input", "tap", str((x1+x2)//2), str((y1+y2)//2))

    def click(text, **options):
        tap(node(text, **options))

    def maybe(text, contains=False):
        return next((n for n in tree().iter("node") if any(text in k if contains else text == k for k in keys(n))), None)

    dimensions = list(map(int, re.findall(r"(\d+)x(\d+)", shell("wm", "size"))[-1]))
    sw, sh = dimensions

    def drag(x, start, end, duration=420):
        shell("input", "swipe", str(int(sw*x)), str(int(sh*start)), str(int(sw*x)), str(int(sh*end)), str(duration))

    def shot(name):
        (out / (name + ".png")).write_bytes(adb("exec-out", "screencap", "-p"))

    def text(value):
        shell("input", "text", value)
        shell("input", "keyevent", "4")

    def measure(name, gestures, traced=False):
        shell("dumpsys", "gfxinfo", APP, "reset")
        trace = None
        path = "/data/misc/perfetto-traces/parity-premium-" + name + ".pftrace"
        if traced:
            config = f'''buffers {{ size_kb: 65536 fill_policy: RING_BUFFER }}
duration_ms: 9100
data_sources {{ config {{ name: "android.surfaceflinger.frametimeline" }} }}
data_sources {{ config {{ name: "linux.process_stats" process_stats_config {{ scan_all_processes_on_start: true }} }} }}
data_sources {{ config {{ name: "linux.ftrace" ftrace_config {{
  ftrace_events: "sched/sched_switch" ftrace_events: "sched/sched_waking"
  atrace_categories: "gfx" atrace_categories: "view" atrace_apps: "{APP}" }} }} }}
'''
            trace = subprocess.Popen(["adb","-s",args.serial,"shell","perfetto","--txt","-c","-","-o",path],
                                     stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
            trace.stdin.write(config.encode())
            trace.stdin.close()
            time.sleep(.35)
        try:
            started = time.monotonic()
            shell("; ".join(gestures), timeout=25)
            raw = shell("dumpsys", "gfxinfo", APP, "framestats")
            record(name + "-gfxinfo.txt", raw)
            summary = FRAME_STATS(raw)
            summary["wall_seconds"] = round(time.monotonic() - started, 3)
            record(name + ".json", json.dumps(summary, indent=2) + "\n")
        finally:
            if trace is not None:
                trace.wait(timeout=13)
                (out / (name + "-perfetto.log")).write_bytes(trace.stdout.read())
                if trace.returncode == 0:
                    adb("pull",path,str(out/(name + ".pftrace")))
                    shell("rm",path)

    def chart_measure():
        chart = maybe("Financial chart")
        if chart is None:
            drag(.46,.79,.46)
            chart = node("Financial chart")
        x1,y1,x2,y2 = box(chart)
        y = (y1+y2)//2
        a,b = x1+(x2-x1)//5, x1+4*(x2-x1)//5
        gestures = [f"input swipe {a} {y} {b} {y} 500",f"input swipe {b} {y} {a} {y} 500"]*6
        measure("trading-chart",gestures)
        if args.trace:
            measure("trading-chart-traced",gestures,True)
        if maybe("Latest") is None:
            drag(.06,.79,.54)
        click("Latest")
        shot("06-chart-working-order")

    def watchlist():
        name = args.watchlist_name
        heading_pattern = rf"(\d+) listings in {re.escape(name)}"
        click("Watchlists")
        if maybe(name) is None:
            click("New watchlist")
            click("Watchlist name")
            text(name.replace(" ", "%s"))
            click("Create")
        else:
            click(name)
        heading = next((n.get("text") for n in tree().iter("node")
                        if re.fullmatch(heading_pattern, n.get("text", ""))), None)
        if heading is None:
            raise RuntimeError("Premium watchlist did not become active")
        count = int(heading.split()[0])
        if count > 10:
            raise RuntimeError("Start the measured watchlist with at most ten listings")
        click("Market")
        search = maybe("currency-option")
        if search is not None and search.get("class") == "android.widget.EditText":
            tap(search)
            shell("input","keycombination","113","29")
            shell("input","keyevent","67")
            shell("input","keyevent","4")
        for _ in range(2):
            drag(.44,.39,.82,320)
        for _ in range(24):
            if count == 10:
                break
            present = next((n for n in tree().iter("node")
                            if n.get("content-desc", "").startswith("Add SYN-")
                            and box(n)[3] - box(n)[1] >= .035 * sh), None)
            if present is None:
                drag(.44,.82,.39,330)
            else:
                target = present.get("content-desc").replace("Add ", "Remove ", 1).replace(" to watchlist", " from watchlist")
                location = box(present)
                tap(present)
                if any(n.get("content-desc") == target and abs(box(n)[1] - location[1]) < .025 * sh
                       for n in tree().iter("node")):
                    count += 1
        click("Watchlists")
        node(f"10 listings in {name}")
        shot("12-watchlist")
        watchlist_measure()

    def watchlist_measure():
        x = int(.454*sw)
        top,bottom = int(.329*sh),int(.791*sh)
        gestures = [f"input swipe {x} {bottom} {x} {top} 450",f"input swipe {x} {top} {x} {bottom} 450"]*6
        measure("watchlist",gestures)
        if args.trace:
            measure("watchlist-traced",gestures,True)
        steps = []
        market = "Discover" if args.legacy_navigation else "Market"
        trade = "Orders" if args.legacy_navigation else "Trade"
        for title in (market, "Watchlists", trade, "Settings", "Watchlists"):
            candidates = [n for n in tree().iter("node") if title in keys(n)]
            selected = max(candidates, key=lambda x:box(x)[3])
            left,top,right,bottom = box(selected)
            steps.append(f"input tap {(left+right)//2} {(top+bottom)//2}; sleep 0.5")
        measure("navigation",steps*2)
        if args.trace:
            measure("navigation-traced",steps*2,True)

    def appearance():
        click("Settings")
        node("Appearance")
        shot("13-settings")
        click("Light")
        shot("14-porcelain-settings")
        click("Market")
        node("Search by symbol or name")
        shot("15-porcelain-market")

    def selected_listing(symbol):
        click("Search by symbol or name")
        shell("input","keycombination","113","29")
        text(symbol)
        click(symbol, skip_editable=True)

    def evidence():
        click("Settings")
        click("Dark")
        click("Market")
        shot("01-market")
        click("Global search")
        node("Search and commands")
        shot("02-command-palette")
        click("Close")
        selected_listing("SYN-CURRENCY-OPTION")
        node("Chart")
        shot("03-instrument")
        chart_measure()
        if maybe("Full chart") is None:
            drag(.09,.36,.76)
        click("Full chart")
        node("Financial chart")
        shot("07-full-chart")
        click("Exit fullscreen")
        for _ in range(4):
            if maybe("Market depth") is not None:
                break
            drag(.08,.80,.37)
        node("Market depth")
        shot("16-market-depth")
        click("Capital")
        node("Available funds")
        shot("11-capital")
        click("Change listing")
        selected_listing("SYN-EQUITY")
        node("Available funds")
        for _ in range(4):
            if maybe("Holdings") is not None:
                break
            drag(.45,.79,.38)
        node("Holdings")
        shot("17-holdings")
        print("PASS final-release chart, market depth and Capital listing selection")

    for service in ("display","thermalservice","battery"):
        record(service + "-start.txt",shell("dumpsys",service))
    try:
        if args.resume == "watchlist":
            watchlist()
            appearance()
            print("PASS watchlist, navigation and light theme")
            return
        if args.resume == "evidence":
            evidence()
            return
        if args.resume == "matched":
            record("launch.txt",shell("am","start","-W","-S","-n",ACTIVITY,"--ez","fixtureProfile","true"))
            node("Live fixture")
            click("Watchlists")
            click(args.watchlist_name)
            node(f"10 listings in {args.watchlist_name}")
            watchlist_measure()
            print("PASS matched ten-listing scroll and workspace sequence")
            return
        if args.resume != "orders" and args.resume != "chart":
            record("launch.txt",shell("am","start","-W","-S","-n",ACTIVITY,"--ez","fixtureProfile","true"))
            node("Live fixture")
            shot("01-market")
            click("Global search")
            node("Search and commands")
            shot("02-command-palette")
            click("Close")
            click("Trade")
            click("Account A")
            node("No orders")
            click("Market")
            click("Search by symbol or name")
            text("currency-option")
            click("SYN-CURRENCY-OPTION")
            node("Chart")
            shot("03-instrument")
            click("Buy")
            click("Product / Select")
            click("Carry")
            click("Quantity")
            text("1.0")
            click("Limit price")
            text("1.995")
            shot("04-exact-ticket")
            click("Review order")
            shot("05-order-review")
            click("Submit synthetic order")
            node("Durably accepted locally",contains=True)
            click("Sell")
            click("Product / Select")
            click("Carry")
            click("Quantity")
            text("0.5")
            click("Limit price")
            text("10.015")
            click("Review order")
            click("Submit synthetic order")
            node("Chart")
        if args.resume != "orders":
            chart_measure()
            control = maybe("Full chart")
            if control is None:
                drag(.06,.44,.72)
                control = node("Full chart")
            tap(control)
            node("Financial chart")
            shot("07-full-chart")
            click("Exit fullscreen")
            click("Trade")
        click("Buy 1.0 / Limit")
        node("Order details")
        shot("08-order-details")
        click("Amend")
        click("Limit price")
        shell("input","keycombination","113","29")
        text("2.010")
        shot("09-amendment")
        click("Submit amendment")
        node("Partially filled",contains=True)
        click("Completed")
        node("Fully filled",contains=True)
        click("Buy 1.0 / Limit")
        node("0.5 at 2.000")
        shot("10-exact-fills")
        click("Close")
        click("Capital")
        node("Available funds")
        shot("11-capital")
        watchlist()
        appearance()
        print("PASS redesigned native search, exact order review, chart, amendment, fills, Capital, watchlist and light theme")
    except Exception:
        shot("failure")
        ET.ElementTree(tree()).write(out / "failure.xml",encoding="utf-8")
        raise
    finally:
        record("memory.txt",shell("dumpsys","meminfo",APP))
        record("perf.log",adb("logcat","-d","-s","ParityFixturePerf:I").decode(errors="replace"))
        for service in ("display","thermalservice","battery"):
            record(service + "-end.txt",shell("dumpsys",service))


if __name__ == "__main__":
    main()
