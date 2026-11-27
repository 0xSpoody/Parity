"""Capture a profileable Parity fixture on a disposable emulator with the LAN disabled."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import time
import xml.etree.ElementTree as ET


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--serial', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--reset-fixture', action='store_true', help='clear only the disposable emulator app data before profiling')
    args = parser.parse_args()
    if not re.fullmatch(r'emulator-\d+', args.serial):
        parser.error('this automation requires a disposable emulator')
    package = 'dev.parity.mobile.fixture'
    component = package + '/dev.parity.mobile.MainActivity'
    out = args.output
    out.mkdir(parents=True, exist_ok=True)

    def adb(*command):
        return subprocess.check_output(['adb', '-s', args.serial, *command], timeout=20)

    def shell(*command):
        return adb('shell', *command).decode(errors='replace')

    def tree():
        shell('uiautomator', 'dump', '/data/local/tmp/parity-fixture.xml')
        return ET.fromstring(adb('exec-out', 'cat', '/data/local/tmp/parity-fixture.xml'))

    def find(text, field='text', match_prefix=False):
        candidates = tree().iter('node')
        return next((node for node in candidates if (node.attrib.get(field, '').startswith(text)
                    if match_prefix else node.attrib.get(field) == text)), None)

    def tap(node):
        x1, y1, x2, y2 = map(int, re.findall(r'\d+', node.attrib['bounds']))
        shell('input', 'tap', str((x1+x2)//2), str((y1+y2)//2))

    def click(text, field='text'):
        node = find(text, field)
        if node is None:
            raise RuntimeError(f'Control unavailable: {text}')
        tap(node)

    def screenshot(label):
        (out / f'{label}.png').write_bytes(adb('exec-out', 'screencap', '-p'))

    def wait(text, seconds=12):
        end = time.monotonic()+seconds
        while time.monotonic() < end:
            node = find(text)
            if node is not None:
                return node
        raise RuntimeError(f'Missing UI evidence: {text}')

    if args.reset_fixture:
        if 'Success' not in shell('pm', 'clear', package):
            raise RuntimeError('could not reset the disposable fixture application')
    starts = []
    for _ in range(3):
        log = shell('am', 'start', '-W', '-S', '-n', component)
        found = re.search(r'TotalTime:\s*(\d+)', log)
        if not found or 'Status: ok' not in log:
            raise RuntimeError(log)
        starts.append(int(found[1]))
        time.sleep(2)
    pid = shell('pidof', package).strip()
    (out/'unfiltered-startup.json').write_text(json.dumps({'cold_total_ms': starts}, indent=2)+'\n')
    wait('Live fixture')
    screenshot('discovery')
    click('Search by symbol or name')
    shell('input', 'text', 'currency-option')
    shell('input', 'keyevent', '4')
    tap(wait('SYN-CURRENCY-OPTION'))
    wait('Live fixture')
    screenshot('instrument-detail')
    click('Add to watchlist')
    click('‹ Back to listings')
    click('Search by symbol or name')
    shell('input', 'keyevent', 'KEYCODE_MOVE_END')
    for _ in 'currency-option':
        shell('input', 'keyevent', 'KEYCODE_DEL')
    shell('input', 'keyevent', '4')
    wait('Synthetic instruments across venues')

    # Pin visible results, then scroll through the catalog. Bound the probes.
    count = 1
    for _ in range(14):
        if count == 10:
            break
        node = find('Add SYN-', field='content-desc', match_prefix=True)
        if node is None:
            shell('input', 'swipe', '500', '1900', '500', '850', '300')
        else:
            tap(node)
            count += 1
    click('Watchlists')
    screenshot('watchlists')
    shell('dumpsys', 'gfxinfo', package, 'reset')
    for _ in range(3):
        shell('input', 'swipe', '480', '1850', '480', '720', '360')
        shell('input', 'swipe', '480', '720', '480', '1850', '360')
    (out/'gfxinfo.txt').write_text(shell('dumpsys', 'gfxinfo', package, 'framestats'), encoding='utf-8')
    (out/'memory.txt').write_text(shell('dumpsys', 'meminfo', package), encoding='utf-8')
    (out/'cpu.txt').write_text(shell('dumpsys', 'cpuinfo'), encoding='utf-8')

    # Reconnect after a real local transport loss while the service remains up.
    shell('am', 'force-stop', package)
    adb('reverse', 'tcp:8790', 'tcp:8792')
    loss = None
    try:
        shell('am', 'start', '-W', '-n', component)
        until = time.monotonic() + 15
        while time.monotonic() < until and loss is None:
            labels = {node.get('text') for node in tree().iter('node')}
            loss = next((label for label in ('Refreshing snapshot', 'Fixture unavailable') if label in labels), None)
        if loss is None:
            raise RuntimeError('the fixture did not present an explicit reconnect or unavailable state')
        screenshot('disconnected')
    finally:
        adb('reverse', 'tcp:8790', 'tcp:8790')
    recovered = time.monotonic()
    wait('Live fixture', seconds=22)
    elapsed = round((time.monotonic() - recovered)*1000)
    click('Watchlists')
    wait(f'{count} listings in Market watch')
    (out/'client.log').write_text(adb('logcat', '-d', '--pid='+pid, '-s', 'ParityFixturePerf:I').decode(), encoding='utf-8')
    new_pid = shell('pidof', package).strip()
    (out/'recovery-client.log').write_text(adb('logcat', '-d', '--pid='+new_pid, '-s', 'ParityFixturePerf:I').decode(), encoding='utf-8')
    (out/'session.json').write_text(json.dumps({'cold_total_ms': starts, 'watchlist_keys': count,
        'during_interruption': loss, 'recovery_until_observed_ms': elapsed}, indent=2)+'\n', encoding='utf-8')


if __name__ == '__main__':
    main()
