"""Run the release asset admission, publication and recovery suite on a disposable database."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import runpy
import socket
import subprocess
import tempfile
import time
import uuid


REPO = Path(__file__).resolve().parents[1]
BASE_EVIDENCE = 'reference-fixture-evidence'


def identity(value):
    return str(uuid.UUID(hashlib.md5(value.encode(), usedforsecurity=False).hexdigest()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pg-bin', type=Path, required=True)
    parser.add_argument('--sizes', type=int, nargs='+', default=[1000, 5000, 10000])
    parser.add_argument('--jobs', type=int, default=4)
    parser.add_argument('--source-pool', type=int, help='Reuse this many source files across the catalogue')
    args = parser.parse_args()
    assert args.sizes == sorted(set(args.sizes)) and all(1 <= size <= 10000 for size in args.sizes)
    assert args.source_pool is None or 32 <= args.source_pool <= args.sizes[-1]
    out = REPO / 'target/asset-infra' / uuid.uuid4().hex
    out.mkdir(parents=True)
    print(out, flush=True)
    pg = args.pg_bin.resolve(strict=True)
    ext = '.exe' if os.name == 'nt' else ''
    binary = REPO / f'target/release/parity-assets{ext}'
    provider = 'parity-synthetic'
    assets = out / 'artwork'
    files = out / 'synthetic-source'
    files.mkdir()
    password = uuid.uuid4().hex
    env = {**os.environ, 'PGPASSWORD': password}
    process_resources = runpy.run_path(str(REPO / 'scripts/test-history-slice.py'))['process_resources']
    for key in ('PGOPTIONS', 'PGSERVICE', 'PGSERVICEFILE'):
        env.pop(key, None)

    def run(label, command, *, ok=True, timeout=900):
        started = time.perf_counter()
        with (out / f'{label}.stdout').open('w', encoding='utf-8') as stdout, (
            out / f'{label}.stderr'
        ).open('w', encoding='utf-8') as stderr:
            with subprocess.Popen(command, cwd=REPO, env=env, stdout=stdout, stderr=stderr) as child:
                try:
                    status = child.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                    raise
                if Path(command[0]) == binary:
                    (out / f'{label}.resources.json').write_text(json.dumps(process_resources(child)))
        assert (status == 0) == ok, (label, status, out)
        return time.perf_counter() - started, (out / f'{label}.stdout').read_text(encoding='utf-8').strip()

    def tool(executable, label, *argv, **kwargs):
        return run(label, [str(pg / f'{executable}{ext}'), *map(str, argv)], **kwargs)

    def asset(label, *argv, **kwargs):
        return run(label, [str(binary), *map(str, argv)], **kwargs)

    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    database = 'parity_test_' + uuid.uuid4().hex
    def sql(label, *argv, db=database):
        return tool('psql', label, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-h', '127.0.0.1',
                    '-p', port, '-U', 'parity_test_admin', '-d', db, *argv)[1]

    def local_review(name, proof, i, *, rights='public_immutable', variant='default', path=None):
        return {'provider': provider, 'source_url': f'https://example.test/synthetic/{i}.svg',
                'file': path if path is not None else f'{i}.svg', 'target': identity(name),
                'variant': variant, 'proof': proof, 'reviewer': 'deterministic test harness',
                'rights': rights, 'rights_reference': 'original synthetic test shapes created for Parity',
                'identity_reference': 'deterministic local catalog fixture'}

    def render_input(i):
        # Include distinct colors/features and deliberately share every tenth source.
        color = f'{(i * 65537) % 0xffffff:06x}'
        (files / f'{i}.svg').write_text('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 256 192">'
            f'<path d="M28 161 L128 14 L228 161 Z" fill="#{color}"/>'
            f'<circle cx="128" cy="{80 + i % 36}" r="22" fill="#ffffff"/></svg>', encoding='utf-8')

    def batch(label, records):
        path = out / f'{label}.jsonl'
        path.write_text(''.join(json.dumps(row) + '\n' for row in records), encoding='utf-8')
        return path

    observations = []
    def note(name, result):
        observations.append(dict(label=name, **result))
        (out / 'measurements.json').write_text(json.dumps(observations, indent=2) + '\n', encoding='utf-8')
        print(name, result, flush=True)

    with tempfile.TemporaryDirectory(prefix='parity-asset-db-') as temp:
        temp = Path(temp)
        data = temp / 'data'
        pw = temp / 'bootstrap-password'
        pw.write_text(password, encoding='ascii')
        tool('initdb', 'initdb', '-D', data, '-U', 'parity_test_admin', '--auth=scram-sha-256',
             '--encoding=UTF8', '--locale=C', f'--pwfile={pw}')
        pw.unlink()
        try:
            tool('pg_ctl', 'start', '-D', data, '-l', out / 'postgres.log', '-w', '-t', '30', '-o', f'-h 127.0.0.1 -p {port}', 'start')
            sql('database', '-c', f'CREATE DATABASE {database}', db='postgres')
            sql('roles', '-f', 'bootstrap/roles.sql')
            sql('execution-fixture-role', '-c', 'CREATE ROLE parity_execution NOLOGIN')
            sql('fixture-temp', '-c', f'GRANT TEMPORARY ON DATABASE {database} TO parity_migrator')
            for path in sorted((REPO / 'migrations').glob('*.sql')):
                sql(path.stem, '-1', '-c', 'SET ROLE parity_migrator', '-f', path)
            for name in ('import_registry', 'reference_registry', 'execution_catalog', 'execution_assets'):
                sql(name, '-c', 'SET ROLE parity_migrator', '-f', f'tests/sql/{name}.sql')
            env['PARITY_ASSET_MIGRATION_URL'] = f'postgresql://parity_test_admin:{password}@127.0.0.1:{port}/{database}'
            asset('migrate', 'migrate')
            asset('migrate-replay', 'migrate')
            assert sql('migration-roles', '-c', "SELECT has_table_privilege('parity_app','artwork.review','INSERT'),"
                       "has_table_privilege('parity_asset_writer','instrument.instrument','UPDATE'),"
                       "has_table_privilege('parity_asset_writer','artwork.review','INSERT')") == 'f|f|t'
            writer = uuid.uuid4().hex
            # Use query variables for the generated password and never send it to a log.
            sql('writer-role', '-c', f"CREATE ROLE parity_logo_test LOGIN PASSWORD '{writer}'; GRANT parity_asset_writer TO parity_logo_test")
            sql('writer-connect', '-c', f'GRANT CONNECT ON DATABASE {database} TO parity_asset_writer')
            env['PARITY_ASSET_DATABASE_URL'] = f'postgresql://parity_logo_test:{writer}@127.0.0.1:{port}/{database}'
            seed = f"SELECT n, md5('synthetic-logo-'||n)::uuid id FROM generate_series(1,{args.sizes[-1]}) n"
            sql('synthetic-catalog', '-c', f"""BEGIN;
                INSERT INTO source.artifact(id,dataset_id,format_version,sha256,source_revision,storage_uri,byte_size,captured_at)
                VALUES (md5('asset-bench-artifact')::uuid,md5('reference-fixture-dataset')::uuid,
                    'synthetic',decode(repeat('4a',32),'hex'),'asset-bench','fixture:asset-bench',0,clock_timestamp());
                INSERT INTO ops.ingestion_run(id,dataset_id,artifact_id,importer_version)
                VALUES (md5('asset-bench-run')::uuid,md5('reference-fixture-dataset')::uuid,
                    md5('asset-bench-artifact')::uuid,'asset-bench');
                SELECT ops.begin_publication(md5('asset-bench-run')::uuid);
                INSERT INTO instrument.instrument(id,kind,display_name,evidence_id)
                SELECT id,'commodity','Synthetic Logo '||n,md5('{BASE_EVIDENCE}')::uuid FROM ({seed}) s;
                INSERT INTO instrument.reference_asset(instrument_id,kind,commodity_code,commodity_unit,evidence_id)
                SELECT id,'commodity','logo-'||n,'unit',md5('{BASE_EVIDENCE}')::uuid FROM ({seed}) s;
                SELECT ops.finish_publication({args.sizes[-1]},'synthetic-logo-catalog','initial',NULL);
                COMMIT;""")
            for i in range((args.source_pool or args.sizes[-1]) + 10):
                if i % 10:
                    render_input(i)
            render_input(0)
            original = {'kind': 'catalog_evidence', 'evidence': identity(BASE_EVIDENCE)}
            issuer = {'kind': 'issuer_registry', 'registry': identity('fixture-corporates'), 'value': 'EXEC1234'}
            authorized = local_review('exec-stock-issuer', issuer, 0)
            matching = batch('coverage-records', [authorized,
                local_review('exec-instrument-currency', original, 1),
                local_review('exec-instrument-stock-future', original, 1),
                local_review('exec-instrument-commodity', original, 2, rights='unresolved')])
            _, counts = asset('coverage', 'import', '--root', assets, '--input', matching, '--files', files)
            assert json.loads(counts) == {'approved': 2, 'quarantined': 2}, counts
            asset('baseline-publish', 'publish', '--root', assets)
            publish = assets / 'logos-v1.json'
            state = json.loads(publish.read_text())['instruments']
            assert state[identity('exec-instrument-equity')] == state[identity('exec-instrument-stock-option')]
            assert state[identity('exec-instrument-currency')] == state[identity('exec-instrument-currency-option')]
            assert identity('exec-instrument-commodity') not in state
            ambiguous = batch('ambiguous-records', [local_review('exec-stock-issuer', issuer, 3)])
            asset('ambiguous-import', 'import', '--root', assets, '--input', ambiguous, '--files', files)
            _, conflicts = asset('ambiguous-publish', 'publish', '--root', assets)
            assert 'ambiguous_variants=' in conflicts and identity('exec-instrument-equity') not in json.loads(publish.read_text())['instruments']
            conflict = sql('conflict-digest', '-c', "SELECT request FROM artwork.review WHERE source_url LIKE '%/3.svg'")
            asset('withdraw', 'withdraw', '--root', assets, conflict)
            asset('resume-publish', 'publish', '--root', assets)
            reference_manifest = publish.read_bytes()
            key = json.loads(reference_manifest)['instruments'][identity('exec-instrument-equity')]['default']
            damaged = assets / 'webp' / key / '128.webp'
            damaged.write_bytes(b'damaged')
            asset('damage-detected', 'verify', '--root', assets, ok=False)
            asset('failed-publication', 'publish', '--root', assets, ok=False)
            assert publish.read_bytes() == reference_manifest
            asset('rebuild', 'rebuild', '--root', assets)
            asset('repaired', 'verify', '--root', assets)
            orphan = assets / 'original' / ('f' * 64)
            orphan.write_bytes(b'orphan')
            asset('reclaim', 'reclaim', '--root', assets, '--apply')
            assert not orphan.exists() and damaged.is_file()
            if args.sizes[-1] < 1000:
                # Preserve the main workload mix while independently exercising the other identity proofs.
                isin = sql('equity-isin', '-c', "SELECT isin FROM instrument.isin_identity WHERE instrument_id=md5('exec-instrument-equity')::uuid")
                assert len(isin) == 12
                series = {'kind': 'exchange_id', 'namespace': identity('provider-token'),
                          'listing': identity('exec-listing-etf'), 'value': 'SYN-etf',
                          'effective': '2026-11-29T00:00:00Z'}
                variants = batch('additional-proofs', [
                    local_review('exec-instrument-equity', {'kind': 'isin', 'value': isin}, 4, variant='dark'),
                    local_review('exec-instrument-etf', series, 5),
                    local_review('exec-instrument-currency', original, 6, path='../outside.svg', rights='private'),
                ])
                _, counts = asset('additional-proofs-import', 'import', '--root', assets, '--input', variants, '--files', files)
                assert json.loads(counts) == {'approved': 2, 'quarantined': 1}, counts
                asset('variant-publish', 'publish', '--root', assets)
                resolved = json.loads(publish.read_text())['instruments']
                equity = resolved[identity('exec-instrument-equity')]
                assert equity == resolved[identity('exec-instrument-stock-future')]
                assert equity['default'] != equity['dark']
                assert identity('exec-instrument-etf') in resolved
            note('gates', {'financial_identity': True, 'permission_quarantine': True, 'ambiguous': True,
                          'withdrawal': True, 'corruption_and_atomic_manifest': True, 'offline_rebuild': True, 'orphan_cleanup': True})

            if args.sizes[-1] >= 1000:
                render_dir = out / 'render-probe'
                render_dir.mkdir()
                samples = []
                for n in range(1, 33):
                    sample, _ = asset(f'render-{n}', 'render', files / f'{n if n % 10 else n - 1}.svg', render_dir)
                    samples.append(sample)
                peaks = [json.loads((out / f'render-{n}.resources.json').read_text()).get('peak_working_set_bytes', 0) for n in range(1, 33)]
                note('render_probe', {'serial_inputs': len(samples), 'seconds': sum(samples), 'bundles_per_s': len(samples) / sum(samples),
                                      'worker_peak_working_set_bytes': max(peaks) or None})

            previous = 0
            for size in args.sizes:
                def source_for(i):
                    if args.source_pool is not None:
                        i = (i - 1) % args.source_pool + 1
                    return i - 1 if i % 10 == 0 else i

                manifest = batch(str(size), (local_review(f'synthetic-logo-{i}', original,
                    source_for(i)) for i in range(1, size + 1)))
                seconds, counts = asset(f'{size}-import', 'import', '--root', assets, '--input', manifest,
                                        '--files', files, '--jobs', args.jobs)
                counts = json.loads(counts)
                assert counts.get('approved', 0) == size - previous and counts.get('unchanged', 0) == previous, counts
                publication, published = asset(f'{size}-publish', 'publish', '--root', assets)
                replay, replayed = asset(f'{size}-replay', 'import', '--root', assets, '--input', manifest,
                                        '--files', files, '--jobs', args.jobs)
                assert json.loads(replayed) == {'unchanged': size}
                stored = [sum(file.stat().st_size for file in (assets / directory).rglob('*') if file.is_file())
                          for directory in ('original', 'webp')]
                # Size of actual encoded bytes, excluding filesystem cluster overhead.
                note(str(size), {'import_s': seconds, 'new_rows_per_s': (size - previous) / seconds, 'jobs': args.jobs,
                                'source_pool': args.source_pool,
                                'publish_s': publication, 'replay_s': replay, 'publication': published,
                                'source_bytes': stored[0], 'webp_bytes': stored[1], 'manifest_bytes': publish.stat().st_size,
                                'importer_parent': json.loads((out / f'{size}-import.resources.json').read_text())})
                previous = size
        finally:
            if (data / 'postmaster.pid').exists():
                tool('pg_ctl', 'stop', '-D', data, '-w', '-t', '60', '-m', 'fast', 'stop')


if __name__ == '__main__':
    main()
