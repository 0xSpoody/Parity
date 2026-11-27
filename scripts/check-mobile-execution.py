"""Exercise the authorized, disposable mobile execution fixture over its pinned TLS endpoint."""
import argparse
import concurrent.futures
import json
import ssl
import time
import urllib.error
import urllib.request
import uuid
from decimal import Decimal

# The certificate has a 127.0.0.1 SAN. Avoid the Windows IPv6-first
# localhost attempt consuming the fixture's two-second delivery lease.
URL = "https://127.0.0.1:8791/mobile/v1/"
AUTH = "Bearer parity-android-disposable-fixture-session-v1"


class Fixture:
    def __init__(self, certificate):
        self.ssl = ssl.create_default_context(cafile=certificate)
        self.samples = []

    def send(self, resource, body=None, session=None, status=200, authorized=True):
        ident = str(uuid.uuid4())
        data = None if body is None else json.dumps(
            {"version": 1, "request_id": ident, "request": body}).encode()
        headers = {"X-Request-ID": ident, "Content-Type": "application/json"}
        if authorized:
            headers["Authorization"] = AUTH
        if session:
            headers["X-Fixture-Session"] = session
        request = urllib.request.Request(URL + resource, data=data, headers=headers)
        started = time.monotonic_ns()
        try:
            response = urllib.request.urlopen(request, context=self.ssl, timeout=4)
        except urllib.error.HTTPError as denied:
            response = denied
        elapsed = (time.monotonic_ns() - started) / 1e6
        with response:
            doc = json.load(response)
            assert response.code == status, (body and body["operation"], status, response.code, doc.get("data"))
            assert response.headers["Cache-Control"] == "no-store"
            assert doc["version"] == 1 and doc["request_id"] == ident
        if body is not None and status == 200:
            self.samples.append((body["operation"], elapsed))
        return doc["data"]

    def call(self, operation, session=None, status=200, **values):
        return self.send("execution", {"operation": operation, **values}, session, status)

    def abandon_receipt(self, session, **values):
        ident = str(uuid.uuid4())
        body = {"version": 1, "request_id": ident, "request": {"operation": "mutate", **values}}
        request = urllib.request.Request(URL + "execution", data=json.dumps(body).encode(),
                                         headers={"Authorization": AUTH, "X-Request-ID": ident,
                                                  "X-Fixture-Session": session, "Content-Type": "application/json"})
        with urllib.request.urlopen(request, context=self.ssl, timeout=4) as response:
            assert response.status == 200
            # The transaction has committed. The client discards the body containing the receipt.

    def await_order(self, session, order, predicate):
        until = time.monotonic() + 21
        while time.monotonic() < until:
            found = self.call("orders", session, order=order)
            if found and predicate(found[0]):
                return found[0]
            time.sleep(.18)
        raise RuntimeError(f"synthetic lifecycle did not advance, final projection: {found}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ca", required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--disabled", action="store_true")
    mode.add_argument("--expiry", action="store_true")
    mode.add_argument("--receipt-loss", action="store_true")
    args = parser.parse_args()
    fixture = Fixture(args.ca)
    health = fixture.send("health")
    assert health["synthetic"]
    if args.disabled:
        assert health["execution"] == "disabled"
        assert fixture.call("login", status=404, slot=0)["error"] == "execution_disabled"
        print("PASS disabled execution")
        return

    assert health["execution"] == "fixture"
    assert fixture.send("execution", {"operation": "login", "slot": 0}, status=401, authorized=False)
    assert fixture.call("orders", status=401)["error"] == "session_unavailable"
    a = fixture.call("login", slot=0)
    b = fixture.call("login", slot=1)
    assert a["account"] != b["account"] and a["session"] != b["session"]
    session = a["session"]
    other = b["session"]
    if args.expiry:
        assert a["expires_in"] <= 10, "start with -SessionSeconds 5"
        time.sleep(a["expires_in"] + .3)
        assert fixture.call("orders", session, status=401)["error"] == "session_unavailable"
        print("PASS lease expiry")
        return
    rows = fixture.send("search?q=SYN-")["rows"]
    market = next(row for row in rows if row["symbol"] == "SYN-CURRENCY-OPTION")
    equity = next(row for row in rows if row["symbol"] == "SYN-EQUITY")
    display = {"instrument": market["instrument"], "listing": market["listing"]}
    ticket = fixture.call("ticket", session, **display)
    assert ticket["tick"] == "5" and ticket["price_scale"] == 3 and ticket["lot"] == "5" and ticket["quantity_scale"] == 1
    assert ticket["orders_enabled"]
    for symbol in ("SYN-EQUITY", "SYN-ETF", "SYN-STOCK-FUTURE", "SYN-COMMODITY-FUTURE", "SYN-CURRENCY-OPTION"):
        row = next(row for row in rows if row["symbol"] == symbol)
        assert fixture.call("ticket", session, instrument=row["instrument"], listing=row["listing"])["choices"]
    balances = fixture.call("account", session, listing=equity["listing"])
    assert balances["source"] == "synthetic_broker" and balances["account"] == a["account"]
    assert balances["holdings"][0]["quantity"] == {"coefficient": "25", "scale": 0}
    other_balances = fixture.call("account", other, listing=equity["listing"])
    assert other_balances["balances"] != balances["balances"]

    def position():
        report = fixture.call("account", session, listing=market["listing"])
        return sum((Decimal(p["quantity"]["coefficient"]).scaleb(-p["quantity"]["scale"])
                    for p in report["positions"] if p["product"] == "carry"), Decimal(0))

    initial_position = position()
    print("PASS routes, exact specifications, broker funds and holdings, account separation")

    binding = {**display, "publication": ticket["publication"], "specification": ticket["specification"]}
    terms = {"quantity": "1.0", "limit": "1.995"}
    choice = {"order_type": "limit", "product": "carry", "validity": "day"}
    assert choice in ticket["choices"]
    action = {"kind": "place", **binding, "side": "buy", "instruction": choice, "terms": terms}
    generation = health["generation"]

    def submit(action, key=None, status=200, lease=session, catalog=generation):
        return fixture.call("mutate", lease, status, key=key or str(uuid.uuid4()), action=action, generation=catalog)

    def recover_abandoned_receipt():
        lost_key = str(uuid.uuid4())
        fixture.abandon_receipt(session, key=lost_key, action=action, generation=generation)
        fixture.call("logout", session)
        renewed = fixture.call("login", slot=0)["session"]
        durable = fixture.call("commands", renewed, key=lost_key)
        assert len(durable) == 1 and durable[0]["key"] == lost_key
        assert submit(action, lost_key, lease=renewed) == durable[0]["receipt"]
        recovered = fixture.await_order(renewed, durable[0]["receipt"]["order"], lambda view: view["status"] == "working")
        events = fixture.call("events", renewed, order=recovered["id"])
        assert sum(e["kind"] == "dispatch_armed" for e in events) == 1
        print("PASS discarded HTTPS receipt, re-authentication and same-key recovery with one dispatch")
        return renewed

    if args.receipt_loss:
        assert fixture.call("logout", recover_abandoned_receipt())
        return

    assert submit(action, status=409, catalog=str(uuid.uuid4()))["error"] == "StaleCatalog"
    assert submit({**action, "specification": str(uuid.uuid4())}, status=409)["error"] == "StaleCatalog"
    assert submit({**action, "terms": {**terms, "quantity": "0.6"}}, status=422)["error"] == "InvalidTerms"
    assert submit({**action, "terms": {**terms, "limit": "2.003"}}, status=422)["error"] == "InvalidTerms"
    assert submit({**action, "instruction": {**choice, "validity": "gtc"}}, status=422)["error"] == "Unsupported"

    key = str(uuid.uuid4())
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        receipts = list(pool.map(lambda _: submit(action, key), range(2)))
    assert receipts[0] == receipts[1]
    accepted = receipts[0]
    order = accepted["order"]
    registered = fixture.await_order(session, order, lambda view: view["status"] == "working")
    assert registered["exchange_accepted"] and registered["filled"] == "0"
    assert fixture.call("fills", session, order=order) == []
    amend = {"kind": "amend", "order": order, "expected": registered["version"], "terms": {**terms, "limit": "2.010"}}
    submit(amend)
    amended = fixture.await_order(session, order, lambda view: view["limit"] == "2010" and not view["action_pending"])
    assert amended["version"] > registered["version"]
    assert submit({"kind": "cancel", "order": order, "expected": registered["version"]}, status=409)["error"] == "StaleOrder"
    partial = fixture.await_order(session, order, lambda view: view["status"] == "partial")
    assert partial["filled"] == "5"
    assert fixture.call("commands", session, key=key)[0]["receipt"] == accepted
    assert submit(action, key, catalog=str(uuid.uuid4())) == accepted
    assert submit({**action, "terms": {**terms, "limit": "2.010"}}, key, status=409)["error"] == "Conflict"
    assert fixture.call("orders", other, order=order) == []
    assert fixture.call("commands", other, key=key) == []
    assert fixture.call("events", other, order=order) == []
    assert not fixture.call("ack", other, event=str(uuid.uuid4()), claim=str(uuid.uuid4()))
    print("PASS exact lot/tick validation, unsupported capability, stale evidence, simultaneous replay, conflict, account authorization")

    filled = fixture.await_order(session, order, lambda view: view["status"] == "filled")
    assert filled["filled"] == "10"
    fills = fixture.call("fills", session, order=order)
    assert len(fills) == 2 and len({f["id"] for f in fills}) == 2
    assert sum(Decimal(f["quantity"]) for f in fills) == 10
    assert all(f["price"] == "2000" for f in fills)
    assert submit({**amend, "expected": filled["version"]}, status=404)["error"] == "order_unavailable"
    assert position() == initial_position + Decimal("1.0")
    print("PASS venue acceptance, stale amendment fence, exact partial and final fills, position observation")

    # The first lease is deliberately lost. A foreign subscriber cannot ACK it.
    first = next(e for e in fixture.call("claim", session) if e["order"] == order)
    assert first["sequence"] == 1
    assert not fixture.call("ack", other, event=first["id"], claim=first["claim"])
    time.sleep(2.15)
    replay = next(e for e in fixture.call("claim", session) if e["order"] == order)
    assert replay["id"] == first["id"] and replay["claim"] != first["claim"]
    assert not fixture.call("ack", session, event=first["id"], claim=first["claim"])
    timeline = fixture.call("events", session, order=order)
    assert [entry["sequence"] for entry in timeline] == list(range(1, len(timeline) + 1))
    for expected in timeline:
        reply = replay if expected["sequence"] == 1 else next(
            e for e in fixture.call("claim", session) if e["order"] == order)
        assert reply["id"] == expected["id"] and reply["sequence"] == expected["sequence"]
        assert fixture.call("ack", session, event=reply["id"], claim=reply["claim"])
    assert not any(e["order"] == order for e in fixture.call("claim", session))
    print(f"PASS ordered delivery and lost-acknowledgement replay ({len(timeline)} exact events)")

    second = submit(action)["order"]
    working = fixture.await_order(session, second, lambda view: view["status"] == "working")
    submit({"kind": "cancel", "order": second, "expected": working["version"]})
    fixture.await_order(session, second, lambda view: view["status"] == "canceled")

    exit_action = {"kind": "exit", **binding, "side": "sell", "product": "carry",
                   "quantity": "1.0", "expected_position": str(initial_position + Decimal("1.0"))}
    exit_order = submit(exit_action)["order"]
    fixture.await_order(session, exit_order, lambda view: view["status"] == "filled")
    assert position() == initial_position
    stale_exit = submit(exit_action)["order"]
    fixture.await_order(session, stale_exit, lambda view: view["status"] == "rejected")
    assert position() == initial_position
    print("PASS cancellation, guarded exact exit and stale broker-position refusal")

    for kind in ("stop_limit", "stop_market"):
        stop_terms = {"quantity": "0.5", "trigger": "2.000"}
        if kind == "stop_limit":
            stop_terms["limit"] = "2.005"
        stop_order = submit({**action, "terms": stop_terms,
                             "instruction": {**choice, "order_type": kind}})["order"]
        fixture.await_order(session, stop_order, lambda view: view["status"] == "awaiting_trigger")
        fixture.await_order(session, stop_order, lambda view: view["status"] == "filled")
        rows = fixture.call("events", session, order=stop_order)
        assert any(event["payload"]["status"] == "triggered" for event in rows)
        assert [f["price"] for f in fixture.call("fills", session, order=stop_order)] == ["2000"]
    expiry_order = submit({**action, "instruction": {**choice, "validity": "ioc"}})["order"]
    fixture.await_order(session, expiry_order, lambda view: view["status"] == "expired")
    ioc_order = submit({**action, "side": "sell", "terms": {"quantity": "1.0"},
                        "instruction": {**choice, "order_type": "market", "validity": "ioc"}})["order"]
    fixture.await_order(session, ioc_order, lambda view: view["status"] == "filled")
    assert position() == initial_position
    print("PASS stop-limit and stop-market trigger evidence, IOC expiry and market IOC fill")

    session = recover_abandoned_receipt()
    assert fixture.call("logout", session)
    assert fixture.call("orders", session, status=401)["error"] == "session_unavailable"
    assert fixture.call("orders", other) == []
    print("PASS logout, expired lease rejection after logout and account isolation")
    for operation in ("mutate", "orders", "claim", "ack"):
        sample = sorted(ms for name, ms in fixture.samples if name == operation)
        print(operation, json.dumps({"n": len(sample), "p50_ms": round(sample[len(sample)//2], 3),
                                     "max_ms": round(sample[-1], 3)}))


if __name__ == "__main__":
    main()
