"""Check the live, isolated mobile fixture against its deterministic historical input."""
import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
import re
import ssl
import subprocess
from time import perf_counter, sleep
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4


def timestamp(value):
    return datetime.fromisoformat(value)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ca", required=True)
    parser.add_argument("--listing", choices=("option", "cash"), default="option")
    parser.add_argument("--require-live", action="store_true", help="check live-to-durable continuity on a warmed fixture")
    parser.add_argument("--canonical-spec", action="store_true", help="require a separate catalog specification identity")
    parser.add_argument("--faults", metavar="PSQL", help="exercise only the disposable chart databases created by the launcher")
    args = parser.parse_args()
    ctx = ssl.create_default_context(cafile=args.ca)
    base = "https://127.0.0.1:8791/mobile/v1"

    def get(path, params=None, authenticate=True):
        request_id = str(uuid4())
        headers = {"X-Request-ID": request_id}
        if authenticate:
            headers["Authorization"] = "Bearer parity-android-disposable-fixture-session-v1"
        url = base + "/" + path + ("?" + urlencode(params) if params else "")
        req = Request(url, headers=headers)
        started = perf_counter()
        try:
            response = urlopen(req, context=ctx, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            content = json.loads(response.read(262_145))
            assert content["version"] == 1 and content["request_id"] == request_id
            return response.status, content["data"], (perf_counter() - started) * 1000

    status, health, _ = get("health")
    assert status == 200 and health["history"] == "fixture"
    if args.listing == "cash":
        rows = get("search", {"q": "SYN-EQ"})[1]["rows"]
        asset = next(row for row in rows if row["symbol"] == "SYN-EQ" and row["venue"] == "FIXTURE-XA")
        other = next(row for row in rows if row["symbol"] == "SYN-EQ" and row["venue"] == "FIXTURE-XB")
        assert asset["instrument"] == other["instrument"] and asset["listing"] != other["listing"]
        assert get("charts/" + other["instrument"], {"listing": other["listing"]})[0] == 404
    else:
        rows = get("search", {"q": "currency-option"})[1]["rows"]
        asset = next(row for row in rows if row["symbol"] == "SYN-CURRENCY-OPTION")
    path = "charts/" + asset["instrument"]
    query = {"listing": asset["listing"], "frame": 5, "limit": 120}
    assert get(path, query, False)[0] == 401
    assert get(path, dict(query, listing=str(uuid4())))[0] == 404
    assert get(path, dict(query, frame=6))[0] == 400
    status, page, latency = get(path, query)
    assert status == 200, (status, page)
    assert page["generation"] == health["generation"]
    series = page["series"]
    assert series["instrument"] == asset["instrument"] and series["listing"] == asset["listing"]
    if args.canonical_spec:
        assert series["specification"] not in (series["listing"], series["instrument"])
    assert series["source"]["dataset"] == health["dataset"]
    assert page["frames"] == [5, 7, 8, 10, 13, 14, 15]
    gap = next(g for g in page["gaps"] if g["kind"] == "InputLoss")
    missing = timestamp(gap["from"])
    assert timestamp(gap["until"]) - missing == timedelta(minutes=1)
    end = missing + timedelta(minutes=36)
    cutover = next((timestamp(g["until"]) for g in page["gaps"] if g["kind"] == "Unavailable"), None)
    dense_start = end - timedelta(minutes=560)
    midnight = datetime.combine((end + timedelta(minutes=1)).date(), datetime.min.time(), timezone.utc)
    sparse = sum(midnight - timedelta(days=28-i) + timedelta(hours=4) < dense_start for i in range(1, 28))
    tick = int(Decimal(asset["tick"]).scaleb(series["price_scale"]))
    step = int(Decimal(asset["step"]).scaleb(series["quantity_scale"]))
    observed = {}
    previous = None
    total = 0
    pages = 0
    cursor = None
    timings = [latency]
    while True:
        pages += 1
        for edition in page["rows"]:
            key = (timestamp(edition["start"]), int(edition["edition"]))
            assert previous is None or previous > key
            previous = key
            total += 1
            observed.setdefault(key[0], []).append(edition)
        cursor = page["cursor"]
        if cursor is None:
            break
        assert pages <= 12
        status, next_page, sample = get(path, dict(query, cursor=cursor))
        assert status == 200, (status, next_page)
        if pages == 1:
            assert get(path, dict(query, cursor=cursor, frame=7))[0] == 409
            assert get(path, dict(query, cursor=cursor))[1] == next_page
        page = next_page
        timings.append(sample)

    amendment = end - timedelta(minutes=21)
    removed = end - timedelta(minutes=22)
    assert missing not in observed
    assert observed[removed][0]["candle"] is None
    assert observed[amendment][0]["candle"]["quality"]["corrected"]
    exact = 0
    minute_bars = {}
    for t, editions in observed.items():
        if not dense_start <= t < end or t in (removed, missing):
            continue
        c = editions[0]["candle"]
        i = sparse + int((t - dense_start).total_seconds()) // 60
        opening = (1930 + i // 9 + abs(i % 85 - 42)) * tick
        expected = [opening, opening + 5 * tick, opening - 5 * tick, opening + (i % 9 - 4) * tick]
        assert [int(c[k]) for k in ["open", "high", "low", "close"]] == expected, (t, c, expected)
        assert int(c["volume"]) == (23 if t == amendment else 18) * step
        assert timestamp(c["end"]) - t == timedelta(minutes=1)
        assert c["session"] is not None and c["quality"]["time"] == "Exchange"
        exact += 1
        minute_bars[t] = c
    assert exact == 558, exact
    live = {}
    if cutover is not None:
        first_live = cutover.replace(second=0, microsecond=0) + timedelta(minutes=1)
        chronological = sorted((t, records) for t, records in observed.items() if t >= first_live)
        live = {"completed_intervals": len(chronological), "final": 0, "multiple_editions": 0}
        for i, (t, records) in enumerate(chronological):
            assert t == first_live + timedelta(minutes=i), (t, first_live, i)
            assert records[0]["candle"]["phase"] != "Active"
            assert all(int(a["revision"]) > int(b["revision"]) for a, b in zip(records, records[1:]))
            live["final"] += records[0]["candle"]["phase"] == "Final"
            live["multiple_editions"] += len(records) > 1
    if args.require_live:
        assert live and live["completed_intervals"] >= 4 and live["final"] >= 1 and live["multiple_editions"] >= 1, live
    frame_counts = {}
    exact_aggregates = 0
    for frame in (7, 8, 10, 13, 14, 15):
        status, result, sample = get(path, dict(query, frame=frame))
        assert status == 200, (frame, status, result)
        frame_counts[frame] = len(result["rows"])
        assert result["rows"]
        timings.append(sample)
        if frame == 7:
            latest = {}
            for row in result["rows"]:
                latest.setdefault(timestamp(row["start"]), row["candle"])
            for at, candle in latest.items():
                bucket = [minute_bars.get(at + timedelta(minutes=i)) for i in range(5)]
                if candle is None or not all(bucket):
                    continue
                assert int(candle["open"]) == int(bucket[0]["open"])
                assert int(candle["high"]) == max(int(x["high"]) for x in bucket)
                assert int(candle["low"]) == min(int(x["low"]) for x in bucket)
                assert int(candle["close"]) == int(bucket[-1]["close"])
                assert int(candle["volume"]) == sum(int(x["volume"]) for x in bucket)
                assert all(x["session"] == candle["session"] for x in bucket)
                exact_aggregates += 1
    assert exact_aggregates > 20

    faults = []
    if args.faults:
        def mutate(target, sql):
            db = urlsplit(os.environ[target])
            assert db.hostname == "127.0.0.1" and db.username == "parity_test_admin"
            assert re.fullmatch(r"/parity_history_test_[a-f0-9]{32}", db.path)
            assert os.environ.get("PGPASSWORD") == db.password
            result = subprocess.check_output([args.faults, "-XAtw", "-v", "ON_ERROR_STOP=1", "-h", db.hostname,
                "-p", str(db.port), "-U", db.username, "-d", db.path[1:], "-c", sql], timeout=5, text=True).strip()
            return result

        probe = get(path, query)[1]["cursor"]
        next_query = dict(query, cursor=probe)
        before = get(path, next_query)[1]
        terminated = mutate("PARITY_MOBILE_HISTORY_URL", "SELECT pg_terminate_backend(pid, 3000) FROM pg_stat_activity "
                            "WHERE datname=current_database() AND application_name='parity-mobile-chart-query'")
        assert terminated == "t", terminated
        code, error, _ = get(path, next_query)
        assert code == 503 and error["error"] == "history_unavailable", (code, error)
        for _ in range(6):
            resumed, after, _ = get(path, next_query)
            if resumed == 200:
                break
            sleep(.1)
        assert resumed == 200 and after == before
        faults.append("reader terminated; signed cursor recovered exact page")
        removed_grant = mutate("PARITY_MOBILE_HISTORY_AUTHORITY", "DELETE FROM source.dataset_permission "
                               "WHERE use_code='display' AND scope_code='mobile-charts'")
        assert removed_grant == "DELETE 1", removed_grant
        code, denied, _ = get(path, next_query)
        assert code == 403 and denied["error"] == "history_denied", (code, denied)
        faults.append("display revoked; signed cursor denied")
    print(json.dumps(dict(symbol=asset["symbol"], listing=asset["listing"], specification=series["specification"], exact_minutes=exact,
        editions=total, pages=pages, gap=gap, tombstone=removed.isoformat(), amendment=amendment.isoformat(),
        timeframe_page_rows=frame_counts, exact_five_minute_buckets=exact_aggregates, live=live, faults=faults,
        https_ms=timings), indent=2))


if __name__ == "__main__":
    main()
