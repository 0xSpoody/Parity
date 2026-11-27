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
    parser.add_argument("--resume", choices=(
        "orders", "fills", "watchlist", "prepare-watchlist", "appearance", "chart", "evidence", "matched", "matched-chart",
        "adaptive", "capital", "carbon", "closeout", "isolation",
    ))
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--watchlist-name", default="Premium review")
    parser.add_argument("--legacy-navigation", action="store_true", help="use Assignment 3 labels for the matched control")
    args = parser.parse_args()
    if args.resume == "adaptive" and not re.fullmatch(r"emulator-\d+", args.serial):
        parser.error("adaptive configuration overrides require a disposable emulator")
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

    def button(rendered, item):
        parents = {child: parent for parent in rendered.iter("node") for child in parent}
        control = item
        while control is not None:
            if control.get("clickable") == "true" and control.get("enabled") == "true":
                return control
            control = parents.get(control)
        return item

    def node(text, contains=False, seconds=18, skip_editable=False, as_control=False):
        labels = (text,) if isinstance(text, str) else text
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            doc = tree()
            for item in doc.iter("node"):
                if skip_editable and item.get("class") == "android.widget.EditText":
                    continue
                if any(label in k if contains else label == k for k in keys(item) for label in labels):
                    return button(doc, item) if as_control else item
        ET.ElementTree(doc).write(out / "last-ui.xml", encoding="utf-8")
        raise RuntimeError("Missing accessible control: " + " or ".join(labels))

    def box(item):
        return tuple(map(int, re.findall(r"\d+", item.get("bounds", ""))))

    def tap(item):
        x1,y1,x2,y2 = box(item)
        shell("input", "tap", str((x1+x2)//2), str((y1+y2)//2))

    def click(text, **options):
        tap(node(text, as_control=True, **options))

    def tab(text):
        rendered = tree()
        expanded = next((item for item in rendered.iter("node") if "Exit fullscreen" in keys(item)), None)
        if expanded is not None:
            tap(button(rendered, expanded))
            rendered = tree()
        matches = [item for item in rendered.iter("node") if text in keys(item)]
        if not matches:
            click(text)
        else:
            tap(button(rendered, max(matches, key=lambda item: box(item)[3])))

    def account_a():
        for _ in range(3):
            choice = maybe("Account A")
            if choice is None or choice.get("selected") == "true":
                return
            tap(choice)
            if maybe("Sign out") is not None:
                return
        node("Sign out")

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
        if chart is None or box(chart)[3] - box(chart)[1] < .18 * sh:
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

    def watchlist(capture_performance=True):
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
        filters = {"Equity", "ETF and funds", "Index", "Futures", "Options"}

        def reset_type_filter(rendered):
            active = next((item for item in rendered.iter("node") if item.get("text") in filters), None)
            if active is not None:
                tap(active)
                click("All Type")
                node("Type")
                return True
            return False

        reset_type_filter(tree())
        search = maybe("currency-option")
        if search is not None and search.get("class") == "android.widget.EditText":
            tap(search)
            shell("input","keycombination","113","29")
            shell("input","keyevent","67")
            shell("input","keyevent","4")
        for _ in range(2):
            drag(.44,.48,.82,320)
        for _ in range(24):
            if count == 10:
                break
            rendered = tree()
            present = next((n for n in rendered.iter("node")
                            if n.get("content-desc", "").startswith("Add SYN-")
                            and box(n)[3] - box(n)[1] >= .035 * sh), None)
            if present is None:
                if not reset_type_filter(rendered):
                    drag(.44,.82,.48,330)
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
        if capture_performance:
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
            rendered = tree()
            candidates = [n for n in rendered.iter("node") if title in keys(n)]
            selected = max(candidates, key=lambda x:box(x)[3])
            left,top,right,bottom = box(button(rendered, selected))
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
        if maybe("Full chart") is None:
            drag(.09,.78,.46)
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
        capital_evidence()
        print("PASS final-release chart, market depth and Capital listing selection")

    def capital_evidence():
        expanded = maybe("Exit fullscreen")
        if expanded is not None:
            tap(expanded)
        click("Global search")
        click("Open Capital")
        node("Broker observations by account and listing")
        account_a()
        click(("Choose listing", "Change listing"))
        selected_listing("SYN-CURRENCY-OPTION")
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
        node("25")
        shot("17-holdings")

    def adaptive():
        previous_scale = shell("settings","get","system","font_scale").strip()
        previous_rotation = shell("wm","user-rotation").strip().split()
        try:
            shell("settings","put","system","font_scale","2.0")
            shell("am","start","-W","-S","-n",ACTIVITY)
            node("Live fixture")
            node("Global search")
            for tab in ("Market","Watchlists","Trade","Capital"):
                node(tab)
            shot("18-market-200-percent")
            click("Watchlists")
            node("New watchlist")
            shell("settings","put","system","font_scale","1.0")
            shell("am","start","-W","-S","-n",ACTIVITY)
            node("Live fixture")
            selected_listing("SYN-CURRENCY-OPTION")
            node("Chart")
            click("Full chart")
            node("Financial chart")
            shell("wm","user-rotation","lock","1")
            until = time.monotonic() + 12
            while time.monotonic() < until:
                if tree().get("rotation") in ("1","3"):
                    break
            else:
                raise RuntimeError("Emulator did not enter landscape")
            node("Financial chart")
            node("Exit fullscreen")
            shot("19-landscape-full-chart")
            click("Exit fullscreen")
            node("Back to listings")
            shot("20-landscape-workspace")
            print("PASS 200% font-scale navigation and landscape chart context")
        finally:
            if previous_scale == "null":
                shell("settings","delete","system","font_scale")
            else:
                shell("settings","put","system","font_scale",previous_scale)
            shell("wm","user-rotation",*previous_rotation)

    def closeout():
        tab("Trade")
        account_a()
        click("Open")
        node("Exchange accepted", contains=True)
        shot("21-orders")
        click("Sell 0.5 / Limit")
        click("Cancel order")
        node("Submit cancellation")
        shot("22-cancellation-preview")
        click("Submit cancellation")
        click("Other")
        node("Cancelled", contains=True)
        shot("23-cancelled")
        mapping = adb("reverse","--list").decode(errors="replace")
        if not re.search(r"\btcp:8790 tcp:8790\b", mapping):
            raise RuntimeError("Fixture reverse mapping was not present")
        adb("reverse","tcp:8790","tcp:1")
        try:
            shell("am","start","-W","-S","-n",ACTIVITY)
            node("Refreshing snapshot", seconds=25)
            shot("24-reconnecting")
        finally:
            adb("reverse","tcp:8790","tcp:8790")
        node("Live fixture", seconds=25)
        shot("25-live-recovered")
        print("PASS native cancellation review and market reconnect")

    def filled_order():
        tab("Trade")
        node("Synthetic execution")
        account_a()
        click("Completed")
        node("Fully filled", contains=True)
        click("Buy 1.0 / Limit")
        node("0.5 at 2.000")
        fills = [item for item in tree().iter("node") if "0.5 at 2.000" in keys(item)]
        if len(fills) != 2:
            raise RuntimeError("Expected both exact broker fills in the order detail")
        shot("10-exact-fills")
        click("Close")

    for service in ("display","thermalservice","battery"):
        record(service + "-start.txt",shell("dumpsys",service))
    try:
        if args.resume == "watchlist":
            watchlist()
            appearance()
            print("PASS watchlist, navigation and light theme")
            return
        if args.resume == "prepare-watchlist":
            record("launch.txt",shell("am","start","-W","-S","-n",ACTIVITY))
            node("Live fixture")
            watchlist(capture_performance=False)
            print("PASS ten-listing watchlist preparation")
            return
        if args.resume == "appearance":
            appearance()
            print("PASS native Carbon and Porcelain screens")
            return
        if args.resume == "carbon":
            click("Settings")
            click("Dark")
            tab("Market")
            return
        if args.resume == "evidence":
            evidence()
            return
        if args.resume == "capital":
            capital_evidence()
            print("PASS Capital listing selection and exact holding")
            return
        if args.resume == "matched":
            record("launch.txt",shell("am","start","-W","-S","-n",ACTIVITY,"--ez","fixtureProfile","true"))
            node("Live fixture")
            tab("Watchlists")
            if maybe(f"10 listings in {args.watchlist_name}") is None:
                click(args.watchlist_name)
            node(f"10 listings in {args.watchlist_name}")
            shot("12-watchlist")
            watchlist_measure()
            print("PASS matched ten-listing scroll and workspace sequence")
            return
        if args.resume == "matched-chart":
            record("launch.txt",shell("am","start","-W","-S","-n",ACTIVITY,"--ez","fixtureProfile","true"))
            node("Live fixture")
            tab("Orders" if args.legacy_navigation else "Trade")
            account_a()
            node("Exchange accepted", contains=True)
            tab("Discover" if args.legacy_navigation else "Market")
            selected_listing("SYN-CURRENCY-OPTION")
            node("Chart")
            shot("03-instrument")
            chart_measure()
            print("PASS matched trading chart with the same working synthetic order")
            return
        if args.resume == "adaptive":
            adaptive()
            return
        if args.resume == "closeout":
            closeout()
            return
        if args.resume == "fills":
            filled_order()
            print("PASS two exact native fills and completed execution state")
            return
        if args.resume == "isolation":
            tab("Trade")
            node("Synthetic execution")
            account_a()
            click("Completed")
            node("Fully filled", contains=True)
            click("Account B")
            node("Sign out")
            click("Completed")
            node("No orders")
            shot("26-empty-second-account")
            click("Account A")
            node("Sign out")
            click("Completed")
            node("Fully filled", contains=True)
            print("PASS account switching isolates order history")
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
        filled_order()
        tab("Capital")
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
