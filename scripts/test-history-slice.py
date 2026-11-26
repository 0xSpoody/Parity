"""Verify the first synthetic history slice against a fresh local TimescaleDB cluster."""
import argparse
import asyncio
from contextlib import suppress
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import runpy
import socket
import subprocess
import time
import uuid


ROOT = Path(__file__).resolve().parents[1]
ACK = ROOT / "experiments/history/drop-receipt-linux.py"


def process_resources(child):
    if os.name != "nt":
        return {}
    import ctypes as c
    from ctypes import wintypes as w

    class Memory(c.Structure):
        _fields_ = [("cb", w.DWORD), ("faults", w.DWORD)] + [
            (name, c.c_size_t) for name in (
                "peak_ws", "ws", "peak_paged", "paged", "peak_nonpaged", "nonpaged", "pagefile", "peak_pagefile"
            )
        ]

    memory = Memory()
    memory.cb = c.sizeof(memory)
    io = (c.c_uint64 * 6)()
    clocks = [w.FILETIME() for _ in range(4)]
    handle = w.HANDLE(int(child._handle))
    result = {}
    if c.windll.kernel32.GetProcessTimes(handle, *[c.byref(clock) for clock in clocks]):
        result["cpu_seconds"] = sum((clock.dwHighDateTime << 32) + clock.dwLowDateTime for clock in clocks[2:]) / 1e7
    if c.windll.psapi.GetProcessMemoryInfo(handle, c.byref(memory), c.sizeof(memory)):
        result["peak_working_set_bytes"] = memory.peak_ws
    if c.windll.kernel32.GetProcessIoCounters(handle, c.byref(io)):
        result.update(process_read_bytes=io[3], process_write_bytes=io[4])
    return result


async def lost_ack(binary, journal, pg_port, env, connection, mode="replay"):
    helpers = runpy.run_path(str(ACK))
    result = asyncio.get_running_loop().create_future()

    async def intercept(reader, client):
        server.close()
        backend = forwarding = None
        try:
            upstream, backend = await asyncio.open_connection("127.0.0.1", pg_port)
            forwarding = asyncio.create_task(helpers["upstream_request"](reader, backend))
            receipt = await helpers["intercept_receipt"]("timescale", upstream, client)
            client.transport.abort()
            result.set_result(receipt)
        except Exception as exc:
            if not result.done():
                result.set_exception(exc)
        finally:
            client.close()
            if backend is not None:
                backend.close()
            if forwarding is not None:
                forwarding.cancel()
                with suppress(asyncio.CancelledError, ConnectionError):
                    await forwarding

    server = await asyncio.start_server(intercept, "127.0.0.1", 0)
    async with server:
        proxy_port = server.sockets[0].getsockname()[1]
        child = await asyncio.create_subprocess_exec(
            str(binary), mode, str(journal),
            *(("--retry-ms", "1200") if mode == "drain" else ()),
            env={**env, "PARITY_HISTORY_SLICE_URL": connection(proxy_port)},
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            receipt, (_, error) = await asyncio.wait_for(
                asyncio.gather(result, child.communicate()), timeout=35
            )
            if child.returncode == 0 or not error:
                raise RuntimeError("client did not detect interruption")
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()
    return {"backend_receipt": receipt, "client_exit": child.returncode}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pg-bin", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=3, choices=range(1, 7))
    parser.add_argument("--profile", action="store_true")
    parser.add_argument("--continuous", action="store_true")
    parser.add_argument("--core", action="store_true")
    parser.add_argument("--integration-only", action="store_true")
    args = parser.parse_args()
    executable = ".exe" if os.name == "nt" else ""
    pg = args.pg_bin.resolve(strict=True)
    binary = (ROOT / f"target/release/parity-history-slice{executable}").resolve(strict=not args.core)
    category = "phase-3-core" if args.core else ("phase-3-continuous" if args.continuous else "phase-3-slice")
    run = ROOT / "target" / category / uuid.uuid4().hex
    run.mkdir(parents=True)
    cluster = run / "cluster"
    print(run, flush=True)

    def record(label, value):
        (run / f"{label}.json").write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")

    def checkpoint(step):
        with (run / "checkpoint.txt").open("a", encoding="utf-8") as out:
            print(step, file=out)
        print(step, flush=True)

    def command(label, args, env=None, *, expected=True, timeout=120, resources=False):
        with (run / f"{label}.stdout").open("w", encoding="utf-8") as out, (
            run / f"{label}.stderr"
        ).open("w", encoding="utf-8") as err:
            with subprocess.Popen(args, cwd=ROOT, env=env, stdout=out, stderr=err) as child:
                try:
                    status = child.wait(timeout=timeout)
                    if Path(args[0]).name == binary.name or resources:
                        record(f"{label}-resources", process_resources(child))
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
                    raise
        if (status == 0) != expected:
            raise RuntimeError(f"{label} exited {status}; inspect its saved diagnostics")
        return (run / f"{label}.stdout").read_text(encoding="utf-8").strip()

    def tool(name):
        return str(pg / f"{name}{executable}")

    def server(label, mode):
        command(label, [tool("pg_ctl"), "-D", str(cluster), "-l", str(run / "postgres.log"),
                        "-w", "-t", "30", *mode], timeout=40)

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    password = uuid.uuid4().hex
    password_file = run / "lab-key"
    password_file.write_text(password + "\n", encoding="ascii")
    env = {**os.environ, "PGPASSWORD": password}
    database = "parity_history_test_" + uuid.uuid4().hex
    benchdb = "parity_history_test_" + uuid.uuid4().hex

    def postgres(label, name, sql):
        return command(label, [tool("psql"), "-X", "-h", "127.0.0.1", "-p", str(port),
                               "-U", "history_lab", "-d", name, "-v", "ON_ERROR_STOP=1",
                               "-At", "-c", sql], env)

    def connect(database_name, pg_port=port):
        return f"postgres://history_lab:{password}@127.0.0.1:{pg_port}/{database_name}?sslmode=disable"

    def slice_command(label, *query, expected=True):
        return command(label, [str(binary), *map(str, query)], env, expected=expected)

    fingerprint = (
        "SELECT 'trades',count(*),md5(string_agg(body::text,'' ORDER BY stream,identity)) "
        "FROM history_slice.observation_identity UNION ALL "
        "SELECT 'candles',count(*),md5(string_agg(value::text,'' ORDER BY stream,edition)) "
        "FROM history_slice.candle UNION ALL "
        "SELECT 'checkpoints',count(*),md5(string_agg((through,sealed,gap_reason)::text,'' ORDER BY stream,id)) "
        "FROM history_slice.epoch"
    )

    try:
        try:
            command("initdb", [tool("initdb"), "-D", str(cluster), "--username=history_lab",
                               "--auth=scram-sha-256", f"--pwfile={password_file}",
                               "--encoding=UTF8", "--locale=C", "--no-instructions", "--data-checksums"])
        finally:
            password_file.unlink()
        with (cluster / "postgresql.conf").open("a", encoding="ascii") as config:
            config.write(f"\nlisten_addresses = '127.0.0.1'\nport = {port}\n"
                         "shared_preload_libraries = 'timescaledb'\n"
                         "timescaledb.telemetry_level = off\nfsync = on\n"
                         "synchronous_commit = on\nfull_page_writes = on\n")
        server("start", ["start"])
        for name in (database, benchdb):
            command(f"create-{name}", [tool("createdb"), "-h", "127.0.0.1", "-p", str(port),
                                      "-U", "history_lab", name], env)
        env["PARITY_HISTORY_SLICE_URL"] = connect(database)
        if args.core:
            env["PARITY_HISTORY_AUTHORITY_URL"] = connect(benchdb)
            env["PARITY_HISTORY_EVIDENCE_DIR"] = str(run)
            output = command("core-build", ["cargo", "test", "--release", "--locked", "--offline",
                "--test", "history_core", "--no-run", "--message-format=json-render-diagnostics"],
                env, timeout=420)
            artifacts = [json.loads(line) for line in output.splitlines()]
            [test_binary] = [a["executable"] for a in artifacts if a["reason"] == "compiler-artifact"
                and a["target"]["name"] == "history_core" and a["executable"]]
            command("integration", [test_binary, "--ignored", "--exact", "isolated_history_core"],
                env, timeout=90, resources=True)
            checkpoint("Core history integration completed.")
            return
        command("integration", ["cargo", "test", "--locked", "--offline", "--test", "history_slice",
                                "--", "--ignored", "--exact",
                                "isolated_continuous_history" if args.continuous else "isolated_vertical_slice"],
                env, timeout=240)
        checkpoint("Isolated history integration and independent oracle passed.")
        if args.integration_only:
            return

        env["PARITY_HISTORY_SLICE_URL"] = connect(benchdb)
        slice_command("migrate", "migrate")
        postgres("environment", benchdb, "SELECT version(),extversion,current_setting('timescaledb.license'),"
                 "current_setting('fsync'),current_setting('synchronous_commit'),"
                 "current_setting('full_page_writes'),current_setting('data_checksums') "
                 "FROM pg_extension WHERE extname='timescaledb'")
        if args.continuous:
            continuous(binary, run, benchdb, port, env, connect, postgres, server,
                       slice_command, checkpoint, record)
            return
        stream = uuid.uuid4()
        predecessor = None
        start = datetime(2026, 2, 1, tzinfo=timezone.utc)

        # Capture and compare with the same producer, then drain the finite journal independently.
        metrics = []
        for trial in range(args.rounds):
            epoch = uuid.uuid4()
            journal = run / f"trial-{trial}.journal"
            command_args = ["produce", "--stream", stream, "--epoch", epoch, "--from",
                            start + timedelta(seconds=4 * trial), "--events", 8000, "--rate", 2000, "--paced"]
            command_args[6] = command_args[6].isoformat().replace("+00:00", "Z")
            if predecessor is not None:
                command_args.extend(("--predecessor", predecessor))
            variants = [("baseline", []), ("capture", ["--journal", journal])]
            samples = {}
            for label, variant in variants if trial % 2 == 0 else reversed(variants):
                samples[label] = json.loads(slice_command(f"{label}-{trial}", *command_args, *variant))
            if samples["baseline"]["live"]["live_digest"] != samples["capture"]["live"]["live_digest"]:
                raise AssertionError("live results differed")
            if trial == 0:
                result = asyncio.run(lost_ack(binary, journal, port, env, lambda p: connect(benchdb, p)))
                record("wire-receipt-loss", result)
                if postgres("lost-ack-prefix", benchdb, "SELECT through FROM history_slice.epoch") != "128":
                    raise AssertionError("lost receipt did not leave its complete atomic prefix")
                checkpoint("Successful COMMIT withheld; 128 durable frame receipts verified.")
            if trial == args.rounds - 1:
                before = postgres("before-stop", benchdb, fingerprint)
                server("immediate-stop", ["-m", "immediate", "stop"])
                slice_command("database-unavailable", "replay", journal, expected=False)
                outage_journal = run / "outage.journal"
                outage = json.loads(slice_command("produce-during-outage", *command_args, "--journal", outage_journal))
                if outage["live"]["live_digest"] != samples["baseline"]["live"]["live_digest"]:
                    raise AssertionError("live digest differed during outage")
                server("restart", ["start"])
                if before != postgres("after-restart", benchdb, fingerprint):
                    raise AssertionError("acknowledged historical prefix changed after database restart")
                journal = outage_journal
                checkpoint("Live path and durable spool continued during database outage; committed state survived immediate restart.")
            persisted = json.loads(slice_command(f"persist-{trial}", "replay", journal,
                                                *(["--profile"] if args.profile else [])))
            progress = persisted["progress"]
            if not progress["sealed"] or progress["gap"] is not None:
                raise AssertionError(f"incomplete historical coverage in trial {trial}: {progress}")
            actual = postgres(f"count-{trial}", benchdb,
                              f"SELECT count(*) FROM history_slice.receipt WHERE epoch='{epoch}'")
            if int(actual) != samples["capture"]["synced_frames_including_close"]:
                raise AssertionError("receipt count differed from durable journal")
            metrics.append({**samples, "persist": persisted, "journal_bytes": journal.stat().st_size})
            record("measurements", metrics)
            predecessor = epoch
            checkpoint(f"Trial {trial + 1}: live digest, capture and durable receipt count verified.")
        before = postgres("before-exact-replay", benchdb, fingerprint)
        slice_command("exact-replay", "replay", journal)
        if before != postgres("after-exact-replay", benchdb, fingerprint):
            raise AssertionError("exact replay changed durable financial outcomes")
        checkpoint("Exact final replay and observation/candle/checkpoint fingerprints passed.")
    finally:
        if (cluster / "postmaster.pid").exists():
            server("final-stop", ["-m", "fast", "stop"])


def continuous(binary, run, database, port, env, connect, postgres, server,
               command, checkpoint, record):
    stream = uuid.uuid4()
    predecessor = None
    at = datetime(2026, 2, 1, tzinfo=timezone.utc)

    def scope(rate, seconds):
        nonlocal at, predecessor
        epoch = uuid.uuid4()
        arguments = ["produce", "--stream", stream, "--epoch", epoch,
                     "--from", at.isoformat().replace("+00:00", "Z"),
                     "--events", rate * seconds, "--rate", rate, "--paced"]
        if predecessor is not None:
            arguments.extend(("--predecessor", predecessor))
        at += timedelta(seconds=seconds)
        predecessor = epoch
        return stream, epoch, arguments

    def verify(label, stream, epoch, capture, drain, complete=True):
        database_rows = postgres(label, database, f"""
            WITH bounds AS (SELECT from_at,until_at FROM history_slice.epoch WHERE id='{epoch}')
            SELECT (SELECT count(*) FROM history_slice.observation_identity,bounds
                      WHERE stream='{stream}' AND effective >= from_at AND effective < until_at),
                   (SELECT count(*) FROM history_slice.observation,bounds
                      WHERE stream='{stream}' AND effective >= from_at AND effective < until_at),
                   (SELECT count(*) FROM history_slice.candle WHERE stream='{stream}' AND epoch='{epoch}'),
                   (SELECT count(*) FROM history_slice.receipt WHERE epoch='{epoch}'),
                   (SELECT through FROM history_slice.epoch WHERE id='{epoch}')""")
        trades, visible, editions, receipts, through = map(int, database_rows.split("|"))
        if not (trades == visible == drain["verified_trade_frames"]
                and editions == drain["verified_editions"]
                and receipts == through == drain["through"] == capture["synced_frames_including_close"]):
            raise AssertionError(f"durable rows and receipts disagree: {label}")
        if complete and (trades != capture["live"]["applied_trades"] or drain["gap"] is not None):
            raise AssertionError(f"incomplete verified coverage: {label}")
        if any((run / f"{label.removesuffix('-rows')}.spool").glob("*.ready")):
            raise AssertionError(f"unreclaimed segment: {label}")
        return {"observations": visible, "editions": editions, "receipts": receipts}

    # The proxy drops the first COMMIT then shuts its listener. Recovery goes directly to PostgreSQL.
    stream, epoch, argv = scope(1000, 2)
    spool = run / "lost-ack.spool"
    cap = json.loads(command("lost-ack-produce", *argv, "--spool", spool))
    record("lost-ack", asyncio.run(lost_ack(binary, spool, port, env,
                                          lambda p: connect(database, p), mode="drain")))
    if (spool / "committed").exists() or not list(spool.glob("*.ready")):
        raise AssertionError("uncertain result reclaimed a segment")
    prefix = int(postgres("lost-ack-before-reconcile", database,
                         f"SELECT through FROM history_slice.epoch WHERE id='{epoch}'"))
    if not 0 < prefix < cap["synced_frames_including_close"]:
        raise AssertionError("fault did not retain a partial committed prefix")
    drained = json.loads(command("lost-ack-drain", "drain", spool, "--profile"))
    verify("lost-ack-rows", stream, epoch, cap, drained)
    checkpoint(f"Lost continuous COMMIT reconciled from durable prefix {prefix}.")

    stream, epoch, argv = scope(2000, 6)
    spool = run / "outage.spool"
    server("outage-stop", ["-m", "immediate", "stop"])
    with (run / "outage.stdout").open("w") as out, (run / "outage.stderr").open("w") as err:
        child = subprocess.Popen([str(binary), *map(str, argv), "--spool", str(spool),
                                  "--segments", "96", "--with-drain", "--profile"],
                                 cwd=ROOT, env=env, stdout=out, stderr=err)
        try:
            for _ in range(100):
                if child.poll() is not None:
                    raise RuntimeError("outage producer exited before database restart")
                if len(list(spool.glob("*.ready"))) >= 12:
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError("outage did not build the expected durable backlog")
            server("outage-restart", ["start"])
            if child.wait(timeout=45):
                raise RuntimeError("outage recovery did not complete")
            record("outage-resources", process_resources(child))
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()
    cap = json.loads((run / "outage.stdout").read_text())
    drained = cap["drain"]
    if not drained["retries"] or drained["oldest_uncommitted_ms"] < 500:
        raise AssertionError("outage did not exercise retry and backlog")
    rows = verify("outage-rows", stream, epoch, cap, drained)
    record("outage", {"capture":cap, "query":rows})
    checkpoint("Drainer retried while producer journaled during database outage; recovery verified exact counts.")

    # All alternatives use the same 8,000-frame stream shape and pacing. Separate scopes keep
    # the evidence and indexes isolated from prior retries and prevent inherited checkpoints.
    cases = [("fresh-128", 2000, 4, ["--fresh-stage", "--batch-frames", "128"]),
             ("reuse-128", 2000, 4, ["--batch-frames", "128"]),
             ("reuse-512", 2000, 4, [])]
    cases += [(f"rate-{rate}", rate, seconds, [])
              for rate, seconds in [(5000, 4), (10000, 4), (25000, 2), (50000, 2), (100000, 1)]]
    cases += [("steady-2000", 2000, 20, [])]
    measurements = []
    for label, rate, seconds, options in cases:
        stream, epoch, argv = scope(rate, seconds)
        spool = run / f"{label}.spool"
        baseline = json.loads(command(f"{label}-baseline", *argv))
        before = postgres(f"{label}-wal-start", database, "SELECT pg_current_wal_insert_lsn()")
        cap = json.loads(command(label, *argv, "--spool", spool, "--with-drain", "--profile", *options))
        after = int(postgres(f"{label}-wal-end", database,
                            f"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'{before}')::bigint"))
        if cap["live"]["live_digest"] != baseline["live"]["live_digest"]:
            raise AssertionError(f"live oracle changed with history enabled: {label}")
        rows = verify(f"{label}-rows", stream, epoch, cap, cap["drain"], complete=False)
        measurement = dict(label=label, rate=rate, seconds=seconds, baseline=baseline["live"],
                           capture=cap, query=rows, cluster_wal_bytes=after)
        measurements.append(measurement)
        record("measurements", measurements)
        checkpoint(f"{label}: {rows['observations']} query-visible trades, gap={cap['drain']['gap']}.")
        if label == "reuse-512" and cap["drain"]["gap"] is not None:
            raise AssertionError("bounded 2000/s diagnostic workload did not preserve coverage")
    postgres("final-sizes", database,
             "SELECT hypertable_size('history_slice.observation'),hypertable_size('history_slice.candle'),"
             "pg_total_relation_size('history_slice.observation_identity'),"
             "pg_total_relation_size('history_slice.receipt')")


if __name__ == "__main__":
    main()
