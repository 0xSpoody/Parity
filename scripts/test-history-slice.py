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
import uuid


ROOT = Path(__file__).resolve().parents[1]
ACK = ROOT / "experiments/history/drop-receipt-linux.py"


async def lost_ack(binary, journal, pg_port, env, connection):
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
            str(binary), "replay", str(journal),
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
    args = parser.parse_args()
    executable = ".exe" if os.name == "nt" else ""
    pg = args.pg_bin.resolve(strict=True)
    binary = (ROOT / f"target/release/parity-history-slice{executable}").resolve(strict=True)
    run = ROOT / "target/phase-3-slice" / uuid.uuid4().hex
    run.mkdir(parents=True)
    cluster = run / "cluster"
    print(run, flush=True)

    def record(label, value):
        (run / f"{label}.json").write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")

    def checkpoint(step):
        with (run / "checkpoint.txt").open("a", encoding="utf-8") as out:
            print(step, file=out)
        print(step, flush=True)

    def command(label, args, env=None, *, expected=True, timeout=120):
        with (run / f"{label}.stdout").open("w", encoding="utf-8") as out, (
            run / f"{label}.stderr"
        ).open("w", encoding="utf-8") as err:
            status = subprocess.run(args, cwd=ROOT, env=env, stdout=out, stderr=err,
                                    timeout=timeout).returncode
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
        command("integration", ["cargo", "test", "--locked", "--offline", "--test", "history_slice",
                                "--", "--ignored", "isolated_vertical_slice"], env, timeout=240)
        checkpoint("Isolated history integration and independent oracle passed.")

        env["PARITY_HISTORY_SLICE_URL"] = connect(benchdb)
        slice_command("migrate", "migrate")
        postgres("environment", benchdb, "SELECT version(),extversion,current_setting('timescaledb.license'),"
                 "current_setting('fsync'),current_setting('synchronous_commit'),"
                 "current_setting('full_page_writes'),current_setting('data_checksums') "
                 "FROM pg_extension WHERE extname='timescaledb'")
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
            persisted = json.loads(slice_command(f"persist-{trial}", "replay", journal))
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


if __name__ == "__main__":
    main()
