"""Verify and sample the real mobile HTTPS logo routes against a local published store."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import json
from pathlib import Path
import ssl
import statistics
import subprocess
import time
from urllib.parse import urlencode
from uuid import UUID, uuid4


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ca', type=Path, required=True)
    parser.add_argument('--store', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--emulator')
    parser.add_argument('--port', type=int, default=8791)
    args = parser.parse_args()
    assert args.emulator is None or args.emulator.startswith('emulator-')
    manifest = json.loads((args.store / 'logos-v1.json').read_text())['instruments']
    expected = str(UUID(hashlib.md5(b'exec-instrument-equity', usedforsecurity=False).hexdigest()))
    fixture_hash = manifest[expected]['default']
    url = f'/assets/logos/{fixture_hash}/64.webp'
    ctx = ssl.create_default_context(cafile=args.ca)
    auth = 'Bearer parity-android-disposable-fixture-session-v1'

    def connection():
        return http.client.HTTPSConnection('127.0.0.1', args.port, context=ctx, timeout=5)

    def get(conn, path, headers=None):
        conn.request('GET', path, headers=headers or {})
        reply = conn.getresponse()
        return reply.status, dict((key.lower(), val) for key, val in reply.getheaders()), reply.read()

    def protected(conn, path):
        return get(conn, path, {'Authorization': auth, 'X-Request-ID': str(uuid4())})

    conn = connection()
    status, headers, data = get(conn, url)
    assert status == 200 and headers['content-type'] == 'image/webp'
    assert headers['cache-control'] == 'public, max-age=31536000, immutable'
    assert (args.store / 'webp' / fixture_hash / '64.webp').read_bytes() == data
    status, cached, empty = get(conn, url, {'If-None-Match': 'W/' + headers['etag']})
    assert status == 304 and empty == b'' and cached['etag'] == headers['etag']
    for bad in ('/assets/logos/bad/64.webp', f'/assets/logos/{fixture_hash}/65.webp',
                f'/assets/logos/{fixture_hash}/..%2Foriginal', f'/assets/logos/{"f"*64}/64.webp'):
        status, unavailable, _ = get(conn, bad)
        assert status == 404 and unavailable['cache-control'] == 'no-store', (status, bad)
    ids = [str(UUID(hashlib.md5(f'exec-instrument-{name}'.encode(), usedforsecurity=False).hexdigest()))
           for name in ('equity', 'stock-option', 'currency-option')]
    batch = '/mobile/v1/logos?' + urlencode({'ids': ','.join(ids)})
    status, _, response = protected(conn, batch)
    assert status == 200 and json.loads(response)['data']['logos'][expected]['default'] == fixture_hash
    assert len(json.loads(response)['data']['logos']) == len(ids)
    assert get(conn, batch)[0] == 401
    status, _, content = protected(conn, '/mobile/v1/search?q=SYN-EQUITY')
    assert status == 200 and any(row.get('logos', {}).get('default') == fixture_hash for row in json.loads(content)['data']['rows'])
    conn.close()

    def request_samples(count, address, reuse=True, private=False):
        samples = []
        conn = connection()
        try:
            for _ in range(count):
                begin = time.perf_counter_ns()
                reply = protected(conn, address) if private else get(conn, address)
                samples.append((time.perf_counter_ns() - begin) / 1e6)
                assert reply[0] == 200
                if not reuse:
                    conn.close()
        finally:
            conn.close()
        return samples

    def record(samples, elapsed):
        return {'n': len(samples), 'p50_ms': statistics.median(samples),
                'p95_ms': statistics.quantiles(samples, n=100)[94],
                'p99_ms': statistics.quantiles(samples, n=100)[98],
                'requests_per_s': len(samples) / elapsed}

    results = {'verified_http_contract': True, 'gateway_manifest_entries': len(manifest)}
    for name, address, reuse, private in [('cold_tls', url, False, False), ('warm_tls', url, True, False),
                                          ('batched_metadata', batch, True, True)]:
        started = time.perf_counter()
        samples = request_samples(100, address, reuse, private)
        results[name] = record(samples, time.perf_counter() - started)
    for workers in (4, 8):
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=workers) as pool:
            samples = [value for run in pool.map(lambda _: request_samples(100, url), range(workers)) for value in run]
        results[f'concurrent_{workers}'] = record(samples, time.perf_counter() - started)
    conn = connection()
    serial = []
    started = time.perf_counter()
    for _ in range(100):
        begin = time.perf_counter_ns()
        for id in ids:
            assert protected(conn, '/mobile/v1/logos?' + urlencode({'ids': id}))[0] == 200
        serial.append((time.perf_counter_ns() - begin) / 1e6)
    results['serial_three_lookup_control'] = record(serial, time.perf_counter() - started)
    conn.close()
    args.output.write_text(json.dumps(results, indent=2) + '\n')
    if args.emulator:
        adb = ['adb', '-s', args.emulator]
        subprocess.run(adb + ['reverse', f'tcp:{args.port}', f'tcp:{args.port}'], check=True, timeout=8)
        try:
            instrument = subprocess.run(adb + ['shell', 'am', 'instrument', '-w', '-e', 'class',
                'dev.parity.mobile.LogoIntegrationTest', '-e', 'logoHash', fixture_hash,
                'dev.parity.mobile.fixture.debug.test/androidx.test.runner.AndroidJUnitRunner'],
                check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=40).stdout
            args.output.with_suffix('.android.log').write_text(instrument, encoding='utf-8')
            assert 'OK (1 test)' in instrument, instrument
        finally:
            subprocess.run(adb + ['reverse', '--remove', f'tcp:{args.port}'], check=True, timeout=8)


if __name__ == '__main__':
    main()
