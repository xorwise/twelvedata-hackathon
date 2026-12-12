"""Kill an isolated process during a WAL spill and again immediately after an acknowledged batch."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
import resource
import sqlite3
import sys
import tempfile
import time

from check_engine import start


def request(base, method, path, body=None, expected=200):
    connection = http.client.HTTPConnection(base.removeprefix("http://"), timeout=30)
    headers = {"Content-Type": "application/json"}
    try:
        connection.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
        response = connection.getresponse()
        data = response.read()
        if response.status != expected:
            raise RuntimeError(f"{method} {path}: HTTP {response.status}, expected {expected}")
        return json.loads(data)
    finally:
        connection.close()


def tick(second, price):
    return {"symbol": "EVAL:HOT", "price": price, "timestamp": f"2026-01-03T02:00:{second:02d}Z"}


def populate(base, owner, count):
    condition = {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 10}}
    ids = set()
    for pos in range(count):
        body = {"name": f"Gate {pos}", "symbols": ["EVAL:HOT"], "condition": condition}
        ids.add(request(base, "POST", f"/users/{owner}/rules", body, expected=201)["rule_id"])
    assert len(ids) == count
    return ids


def check_history(base, owner, rules, events):
    listing = request(base, "GET", f"/users/{owner}/rules")["rules"]
    assert {rule["rule_id"] for rule in listing} == rules
    alerts = request(base, "GET", f"/users/{owner}/alerts")["alerts"]
    actual = Counter((item["rule_id"], item["symbol"], item["triggered_at"]) for item in alerts)
    expected = Counter((key, "EVAL:HOT", stamp) for key in rules for stamp in events)
    assert actual == expected, f"unexpected alerts for {owner}: missing={sum((expected-actual).values())} extra={sum((actual-expected).values())}"
    return {item["alert_id"] for item in alerts}


def measure(args, folder):
    database = folder / "engine.sqlite"
    env = dict(PATH=os.environ["PATH"], HOST="127.0.0.1", PORT="0", DB_PATH=str(database), NO_PROXY="*")
    owners = [f"owner{index}" for index in range(args.users)]
    rounds = max(4, (40000 + args.users * args.rules - 1) // (args.users * args.rules))
    assert rounds <= 25, "use at least 1600 rules in total to guarantee a spill"
    batch = [tick(second, 11 if second % 2 else 9) for second in range(1, rounds * 2)]
    events = [entry["timestamp"] for entry in batch if entry["price"] == 11]
    server, base = start(env)
    try:
        with ThreadPoolExecutor(max_workers=10) as pool:
            rules = dict(zip(owners, pool.map(lambda owner: populate(base, owner, args.rules), owners)))
            status = request(base, "GET", "/status")
            assert status["rules"] == len(owners) * args.rules and status["groups"] == 1
            print(f"Loaded {status['rules']} rules, {len(owners)} owners, {len(events)} crossings on one symbol", flush=True)
            assert request(base, "POST", "/eval/ticks", {"ticks": [tick(0, 9)]}) == {"accepted": 1}
            wal = Path(str(database) + "-wal")
            observer = sqlite3.connect(database)
            try:
                assert observer.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
                assert wal.stat().st_size == 0
                pending = pool.submit(request, base, "POST", "/eval/ticks", {"ticks": batch})
                deadline = time.monotonic() + 15
                while wal.stat().st_size < 65536:
                    if pending.done() or time.monotonic() >= deadline:
                        raise RuntimeError("could not observe an in-progress spill; increase the batch size")
                    time.sleep(0.0005)
                server.kill()
                server.wait(timeout=10)
                try:
                    pending.result()
                except (ConnectionError, http.client.RemoteDisconnected):
                    pass
                else:
                    raise RuntimeError("batch was acknowledged before the fault; retry with more rules")
                print(f"SIGKILL during pending POST, WAL bytes={wal.stat().st_size}", flush=True)
            finally:
                observer.close()
            server, base = start(env)
            list(pool.map(lambda owner: check_history(base, owner, rules[owner], []), owners))
            began = time.monotonic()
            assert request(base, "POST", "/eval/ticks", {"ticks": batch}) == {"accepted": len(batch)}
            elapsed = time.monotonic() - began
            server.kill()
            server.wait(timeout=10)
            print(f"SIGKILL after acknowledged retry, {len(owners) * args.rules * len(events)} alerts committed in {elapsed:.3f}s", flush=True)
            server, base = start(env)
            request(base, "POST", "/eval/ticks", {"ticks": batch}, expected=400)
            assert request(base, "POST", "/eval/ticks", {"ticks": [tick(len(batch), 11)]}) == {"accepted": 1}
            identifiers = set().union(*pool.map(lambda owner: check_history(base, owner, rules[owner], events), owners))
            assert len(identifiers) == len(owners) * args.rules * len(events)
    finally:
        if server.poll() is None:
            server.terminate()
            server.wait(timeout=12)
    with sqlite3.connect(database) as db:
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    peak = usage.ru_maxrss / (1024 * 1024 if sys.platform == "darwin" else 1024)
    print(f"PASS: no partial commits, duplicates or missing alerts; integrity ok. Peak child RSS {peak:.1f} MiB; CPU {usage.ru_utime+usage.ru_stime:.2f}s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--users", type=int, default=200)
    parser.add_argument("--rules", type=int, default=50, help="rules per user")
    with tempfile.TemporaryDirectory() as directory:
        measure(parser.parse_args(), Path(directory))
