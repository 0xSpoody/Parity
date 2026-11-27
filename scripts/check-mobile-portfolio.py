"""Independent verification of the local portfolio fixture over its TLS route."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from http.client import HTTPSConnection, RemoteDisconnected
import json
import math
import os
from pathlib import Path
import subprocess
import threading
import time
import uuid
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

from importlib.util import module_from_spec, spec_from_file_location


spec = spec_from_file_location("mobile_execution_fixture", Path(__file__).with_name("check-mobile-execution.py"))
execution = module_from_spec(spec)
spec.loader.exec_module(execution)


def money(obj):
    return None if obj is None else Decimal(obj["coefficient"]).scaleb(-obj["scale"])


def percentiles(values):
    values = sorted(values)
    return {label: round(values[math.ceil(q * len(values)) - 1], 3)
            for label, q in [("p50", .5), ("p95", .95), ("p99", .99), ("max", 1)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ca", required=True)
    parser.add_argument("--measure", type=int, default=0)
    parser.add_argument("--measure-only", action="store_true")
    parser.add_argument("--psql", type=Path)
    parser.add_argument("--mixed", action="store_true")
    args = parser.parse_args()
    fixture = execution.Fixture(args.ca)
    health = fixture.send("health")
    initial_auth = fixture.call("login", slot=0)
    auth = initial_auth["session"]
    other_auth = fixture.call("login", slot=1)["session"]

    def query(kind, session=auth, status=200, **params):
        return fixture.call("portfolio", session, status, query={"kind": kind, **params})

    def stream(session, epoch, after, market):
        request_id = str(uuid.uuid4())
        url = execution.URL + "portfolio/stream?" + urlencode(dict(epoch=epoch, after=after, market=market))
        return request_id, urlopen(Request(url, headers={"Authorization": execution.AUTH,
                          "X-Request-ID": request_id, "X-Fixture-Session": session}), context=fixture.ssl, timeout=4)

    query("snapshot", session=None, status=401)
    second = query("snapshot", other_auth)
    assert second["account"] != initial_auth["account"]
    assert money(second["economic"]) == 0 and second["open_positions"] == 0
    deadline = time.monotonic() + 25
    while True:
        first = query("snapshot")
        if first["coverage"] == "complete" and first["economic"] is not None:
            break
        assert time.monotonic() < deadline, first
        time.sleep(.2)
    assert first["account"] == initial_auth["account"]
    assert first["revision"] == 2 and first["open_positions"] == 1
    assert money(first["cash"]) == 1250 and money(first["capital"]) == 1500
    rows = query("holdings", revision=first["revision"])["rows"]
    assert len(rows) == 1
    row = rows[0]
    assert money(row["quantity"]) == 25 and money(row["basis"]) == 250
    assert money(row["value"]) == money(row["price"]) * 25
    assert money(row["unrealized"]) == money(row["value"]) - 250
    lots = query("lots", key=row["key"], revision=first["revision"], offset=0)
    assert len(lots["rows"]) == 1 and money(lots["rows"][0]["quantity"]) == 25
    assert money(lots["rows"][0]["gross"]) == 250
    query("lots", other_auth, status=403, key=row["key"], revision=second["revision"], offset=0)
    query("delta", other_auth, status=409, epoch=first["epoch"], after=first["revision"], market=first["market"])
    query("delta", status=409, epoch=str(uuid.uuid4()), after=first["revision"], market=first["market"])
    journals = query("transactions", revision=first["revision"], after=0)["rows"]
    assert [entry["classification"] for entry in journals] == ["deposit", "trade"]
    shock = query("scenario", revision=first["revision"], shock=.1)
    assert abs(Decimal(str(shock["after"])) - (1250 + (Decimal(str(shock["before"])) - 1250) * Decimal("1.1"))) < Decimal(".0000001")
    print("PASS scoped snapshot, exact holding arithmetic and lot basis, journal, scenario, empty account, invalid epoch and cross-account denial")

    if args.measure:
        values = []
        profiles = []
        stop = threading.Event()
        background = ThreadPoolExecutor(max_workers=4)
        tasks = []
        if args.mixed:
            asset = next(row for row in fixture.send("search?q=SYN-EQ")["rows"]
                         if row["venue"] == "FIXTURE-XA")
            path = ("charts/" + asset["instrument"] + "?listing=" + asset["listing"] + "&frame=5&limit=30")

            def reader(kind):
                client = execution.Fixture(args.ca)
                n = 0
                while not stop.is_set():
                    if kind == "history":
                        client.send(path)
                    else:
                        client.call("portfolio", auth, query={"kind": "analytics"})
                    n += 1
                    stop.wait(.04)
                return kind, n

            def writer():
                client = execution.Fixture(args.ca)
                listing, instrument = row["key"]["listing"], row["key"]["instrument"]
                ticket = client.call("ticket", other_auth, listing=listing, instrument=instrument)
                for _ in range(4):
                    client.call("mutate", other_auth, key=str(uuid.uuid4()), generation=health["generation"],
                                action={"kind": "place", "listing": listing, "instrument": instrument,
                                        "publication": ticket["publication"], "specification": ticket["specification"],
                                        "side": "buy", "instruction": {"order_type": "market", "product": "delivery", "validity": "ioc"},
                                        "terms": {"quantity": "1"}})
                    time.sleep(.12)
                return "account_b_durable_commands", 4

            def subscriber():
                cursor, market, records = first["revision"], first["market"], 0
                while not stop.is_set():
                    request, response = stream(auth, first["epoch"], cursor, market)
                    with response:
                        for line in response:
                            record = json.loads(line)
                            assert record["request_id"] == request and "status" not in record
                            delta = record["data"]
                            assert delta["after"] == cursor
                            cursor = delta["through"]
                            if delta["display"]:
                                market = delta["display"]["market"]
                            records += 1
                            if stop.is_set():
                                break
                return "subscription_frames", records

            tasks.extend(background.submit(reader, kind) for kind in ["history", "analytics"])
            tasks.append(background.submit(writer))
            tasks.append(background.submit(subscriber))
        persistent = HTTPSConnection("127.0.0.1", 8791, timeout=4, context=fixture.ssl)
        reused = 0
        retried = 0
        before = time.perf_counter()
        try:
            for i in range(args.measure+20):
                ident = str(uuid.uuid4())
                body = json.dumps({"version": 1, "request_id": ident, "request": {
                    "operation": "portfolio", "query": {"kind": "snapshot"}}})
                begin = time.perf_counter_ns()
                prior_socket = persistent.sock
                headers = {"Authorization": execution.AUTH, "X-Request-ID": ident,
                           "X-Fixture-Session": auth, "Content-Type": "application/json"}
                for attempt in range(2):
                    try:
                        persistent.request("POST", "/mobile/v1/execution", body, headers)
                        wire = persistent.getresponse()
                        result = json.loads(wire.read())
                        break
                    except (RemoteDisconnected, ConnectionResetError, BrokenPipeError):
                        if attempt:
                            raise
                        retried += i >= 20
                        persistent.close()
                elapsed = (time.perf_counter_ns()-begin)/1e6
                assert wire.status == 200 and result["request_id"] == ident
                reply = result["data"]
                assert not reply["pending"]
                if i >= 20:
                    reused += prior_socket is not None and persistent.sock is prior_socket
                    values.append(elapsed)
                    if reply.get("timings_us"):
                        profiles.append(reply["timings_us"])
                elif i == 19:
                    before = time.perf_counter()
        finally:
            elapsed = time.perf_counter()-before
            persistent.close()
            stop.set()
            background.shutdown()
        if tasks:
            print("PORTFOLIO_MIXED", json.dumps(dict(task.result() for task in tasks)), flush=True)
        print("PORTFOLIO_SNAPSHOT_TLS", json.dumps({
            "n": len(values), "ops_s": round(len(values) / elapsed, 2),
            "socket_reuses": reused, "retries": retried,
            "milliseconds": percentiles(values), "samples_ms": values,
            "stage_percentiles": {name: percentiles([sample[name] for sample in profiles]) for name in profiles[0]
                if profiles[0][name] is not None} if profiles else {},
            "profiled_server_ms": percentiles([(sample["first_authorization"] + sample["snapshot_value_build"] +
                sample["last_authorization"]) / 1000 for sample in profiles]) if profiles else {},
        }), flush=True)
    if args.measure_only:
        return

    listing = row["key"]["listing"]
    instrument = row["key"]["instrument"]
    ticket = fixture.call("ticket", auth, listing=listing, instrument=instrument)
    instruction = {"order_type": "market", "product": "delivery", "validity": "ioc"}
    assert instruction in ticket["choices"]
    action = {"kind": "place", "listing": listing, "instrument": instrument,
              "publication": ticket["publication"], "specification": ticket["specification"],
              "side": "buy", "instruction": instruction, "terms": {"quantity": "2"}}
    key = str(uuid.uuid4())
    fixture.abandon_receipt(auth, key=key, generation=health["generation"], action=action)
    recovered = fixture.call("commands", auth, key=key)
    assert len(recovered) == 1
    order = recovered[0]["receipt"]["order"]
    fixture.await_order(auth, order, lambda item: item["status"] == "filled")
    cutoff = time.monotonic() + 15
    while True:
        delta = query("delta", epoch=first["epoch"], after=first["revision"], market=first["market"])
        if delta["through"] > first["revision"] and delta["display"] is not None:
            break
        assert time.monotonic() < cutoff, delta
        time.sleep(.1)
    replay = query("delta", epoch=first["epoch"], after=first["revision"], market=first["market"])
    assert [e["id"] for e in replay["entries"]] == [e["id"] for e in delta["entries"]]
    assert delta["through"] == first["revision"] + 1 and len(delta["entries"]) == 1
    assert delta["entries"][0]["sequence"] == delta["through"]
    assert money(delta["entries"][0]["quantity"]) == 2
    stream_id, connection = stream(auth, first["epoch"], first["revision"], first["market"])
    with connection:
        packet = json.loads(connection.readline())
        assert packet["request_id"] == stream_id and packet["version"] == 1
        assert packet["data"]["entries"] == delta["entries"]
        cursor = packet["data"]["through"]
        next_packet = json.loads(connection.readline())["data"]
        assert next_packet["after"] == cursor and next_packet["entries"] == []
    assert delta["display"]["coverage"] == "incomplete" and delta["display"]["economic"] is None
    position = query("holdings", revision=delta["through"])["rows"][0]
    assert money(position["quantity"]) == 27
    fixture.call("logout", auth)
    query("snapshot", status=401)
    refreshed = fixture.call("login", slot=0)["session"]
    assert query("snapshot", refreshed)["revision"] == delta["through"]
    _, connection = stream(refreshed, first["epoch"], delta["through"], first["market"])
    with connection:
        assert json.loads(connection.readline())["data"]["entries"] == []
        fixture.call("logout", refreshed)
        while True:
            packet = json.loads(connection.readline())
            if packet.get("status") == 401:
                break
            assert packet["data"]["entries"] == []
    refreshed = fixture.call("login", slot=0)["session"]
    with ThreadPoolExecutor(max_workers=4) as threads:
        replies = list(threads.map(lambda _: query("snapshot", refreshed), range(16)))
    assert {reply["revision"] for reply in replies} == {delta["through"]}
    print("PASS lost execution receipt, exact applied fill, reliable delta retry, missing fees, logout revocation and resnapshot")

    if args.psql:
        target = urlsplit(os.environ["PARITY_MOBILE_TEST_DATABASE_URL"])
        database = target.path[1:]
        assert target.hostname == "127.0.0.1" and target.username == "parity_test_admin"
        assert database.startswith("parity_test_") and len(database) == 44
        def admin(statement):
            subprocess.run([str(args.psql), "-X", "-w", "-v", "ON_ERROR_STOP=1",
                "-h", target.hostname, "-p", str(target.port), "-U", target.username,
                "-d", database, "-c", statement], check=True, timeout=8, capture_output=True)

        admin("""UPDATE source.dataset_permission
          SET recorded_during=tstzrange(lower(recorded_during),transaction_timestamp(),'[)')
          WHERE scope_code='mobile-portfolio' AND use_code='display' AND upper_inf(recorded_during)""")
        query("snapshot", refreshed, status=403)
        query("analytics", refreshed, status=403)
        time.sleep(1.4)
        admin("""INSERT INTO source.dataset_permission(dataset_id,use_code,scope_code,decision,terms_ref,effective_during)
          SELECT dataset_id,'display',scope_code,'allow','isolated synthetic fixture',
          tstzrange(transaction_timestamp()-interval '1 second',NULL,'[)')
          FROM source.dataset_permission WHERE scope_code='mobile-portfolio' AND use_code='derive' AND upper_inf(recorded_during)""")
        deadline = time.monotonic()+8
        while True:
            restored = query("snapshot", refreshed)
            if not restored["pending"]:
                break
            assert time.monotonic() < deadline
            time.sleep(.2)
        assert restored["epoch"] != first["epoch"] and restored["revision"] == delta["through"]
        query("delta", refreshed, status=409, epoch=first["epoch"], after=delta["through"], market=first["market"])
        print("PASS source revocation denied snapshots and analytics, rotated epoch and recovered durable revision")


if __name__ == "__main__":
    main()
