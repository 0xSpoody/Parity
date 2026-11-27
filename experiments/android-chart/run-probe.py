"""Run only against an explicitly selected, disposable Android emulator."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--serial', required=True)
    parser.add_argument('--adb', default='adb')
    parser.add_argument('--apk', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--stride', type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    if not re.fullmatch(r'emulator-\d+', args.serial):
        parser.error('select a disposable emulator serial, not a physical device')
    package = 'dev.parity.chartprobe'
    args.output.mkdir(parents=True, exist_ok=True)

    def adb(*command):
        return subprocess.check_output([args.adb, '-s', args.serial, *command], timeout=20)

    def open_probe(host, rows, still=False):
        command = ['shell', 'am', 'start', '-W', '-S', '-n', package + '/.ProbeActivity',
                   '--es', 'host', host, '--ei', 'rows', str(rows), '--ei', 'stride', str(args.stride)]
        if still:
            command += ['--ez', 'still', 'true']
        launch = adb(*command).decode().strip()
        if 'Status: ok' not in launch:
            raise RuntimeError(launch)
        return adb('shell', 'pidof', package).decode().strip()

    results = []
    print(adb('install', '-r', str(args.apk.resolve())).decode().strip(), flush=True)
    for index, (host, rows) in enumerate([
        ('view', 250), ('compose', 250), ('view', 500), ('compose', 500),
        ('compose', 500), ('view', 500), ('compose', 1000), ('view', 1000),
    ], 1):
        pid = open_probe(host, rows)
        until = time.monotonic() + 18
        result = ''
        while not result and time.monotonic() < until:
            log = adb('logcat', '-d', '--pid=' + pid, '-s', 'ParityChartProbe:I').decode()
            result = next((line.split('mode=', 1)[1] for line in log.splitlines() if 'mode=' in line), '')
            if not result:
                time.sleep(0.5)
        if not result:
            raise RuntimeError(f'probe sample missing: {host} {rows}, pid {pid}')
        values = dict(part.split('=', 1) for part in ('mode=' + result).split())
        if values['hardware'] != 'true' or int(values['n']) == 0:
            raise RuntimeError(values)
        memory = adb('shell', 'dumpsys', 'meminfo', pid).decode()
        (args.output / f'memory-{index}.log').write_text(memory, encoding='utf-8')
        pss = re.search(r'TOTAL PSS:\s+(\d+)', memory)
        if pss:
            values['post_run_pss_kib'] = int(pss[1])
        results.append(values)
        (args.output / 'results.json').write_text(json.dumps(results, indent=2) + '\n', encoding='utf-8')
        print(values, flush=True)
    for host in ('view', 'compose'):
        open_probe(host, 500, still=True)
        time.sleep(1)
        (args.output / f'{host}-static.png').write_bytes(adb('exec-out', 'screencap', '-p'))


if __name__ == '__main__':
    main()
