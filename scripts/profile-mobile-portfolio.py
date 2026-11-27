"""Exercise the release Portfolio workspace on the specified disposable emulator."""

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
    args = parser.parse_args()
    if not re.fullmatch(r"emulator-\d+", args.serial):
        parser.error("use the disposable emulator only")
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    xml = "/data/local/tmp/parity-portfolio-ui.xml"

    def adb(*command):
        return subprocess.check_output(["adb", "-s", args.serial, *command], timeout=35)

    def shell(*command):
        return adb("shell", *command).decode(errors="replace")

    def view(label):
        for _ in range(7):
            shell("uiautomator", "dump", xml)
            try:
                root = ET.fromstring(adb("exec-out", "cat", xml))
            except (ET.ParseError, subprocess.SubprocessError):
                continue
            nodes = [item for item in root.iter("node") if label in (item.get("text"), item.get("content-desc"))]
            if nodes:
                item = nodes[-1]
                parents = {child: parent for parent in root.iter("node") for child in parent}
                while item in parents and item.get("clickable") != "true":
                    item = parents[item]
                return [int(x) for x in re.findall(r"\d+", item.attrib["bounds"])]
        raise RuntimeError("missing accessible control: " + label)

    def tap(bounds):
        x, y, right, bottom = bounds
        shell("input", "tap", str((x + right) // 2), str((y + bottom) // 2))

    def click(label):
        tap(view(label))

    def save(name, value):
        (out / name).write_text(value, encoding="utf-8")

    def screenshot(name):
        (out / (name + ".png")).write_bytes(adb("exec-out", "screencap", "-p"))

    def sample(name, work):
        shell("dumpsys", "gfxinfo", APP, "reset")
        start = time.perf_counter()
        work()
        wall = time.perf_counter() - start
        raw = shell("dumpsys", "gfxinfo", APP, "framestats")
        save(name + "-gfxinfo.txt", raw)
        result = FRAME_STATS(raw)
        result["wall_seconds"] = wall
        save(name + ".json", json.dumps(result, indent=2) + "\n")

    shell("am", "force-stop", APP)
    shell("am", "start", "-W", "-n", ACTIVITY, "--ez", "fixtureProfile", "true")
    view("Live fixture")
    click("Portfolio")
    click("Account A")
    view("Economic value")
    screenshot("overview")
    sample("live-overview", lambda: time.sleep(10))
    holdings = view("Holdings")
    tap(holdings)
    view("Transactions")
    screenshot("holdings")
    sample("holdings-swipes", lambda: shell(
        "input swipe 550 1700 550 850 210; input swipe 550 850 550 1700 210; "
        "input swipe 550 1700 550 850 210; input swipe 550 850 550 1700 210"))
    navigation = [view(label) for label in ("Performance", "Risk", "Exposure", "Holdings")]
    sample("portfolio-navigation", lambda: [tap(item) for _ in range(3) for item in navigation])
    click("Exposure")
    screenshot("exposure")
    segments = shell("logcat", "-d", "-s", "ParityFixturePerf:I")
    save("allocation-and-load.log", "\n".join(
        line for line in segments.splitlines() if "portfolio_snapshot_ms=" in line or "display_hz=" in line))
    save("display.txt", shell("dumpsys", "display"))
    save("memory.txt", shell("dumpsys", "meminfo", APP))


if __name__ == "__main__":
    main()
