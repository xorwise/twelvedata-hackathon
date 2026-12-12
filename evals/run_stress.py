"""Exact black-box stream checks and concurrent load for the Twelve Data engine."""

import argparse
import http.client
import json
import math
import secrets
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote, urlencode, urlsplit

from extend_cases import PRICE, compare, indicator, nested, rule


BASE = datetime(2026, 12, 10, 23, tzinfo=timezone.utc)
SINCE = "2026-12-10T00:00:00Z"


@lru_cache(maxsize=4096)
def stamp(ms):
    return (BASE + timedelta(milliseconds=ms)).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def tick(symbol, ms, price):
    return {"symbol": symbol, "timestamp": stamp(ms), "price": price}


def require(ok, message):
    if not ok:
        raise ValueError(message)


@lru_cache(maxsize=4096)
def instant(value):
    require(isinstance(value, str) and value.endswith(("Z", "+00:00")), f"not a UTC timestamp: {value!r}")
    utc = value[:-1] if value.endswith("Z") else value[:-6]
    seconds, point, fraction = utc.partition(".")
    datetime.strptime(seconds, "%Y-%m-%dT%H:%M:%S")
    require(not point or fraction.isdigit(), f"invalid fractional seconds: {value}")
    return seconds + "." + fraction.rstrip("0")


class Engine:
    def __init__(self, url, prefix):
        self.url = url
        self.prefix = prefix
        self.users = []

    def request(self, method, path, status, body=None):
        connection = http.client.HTTPSConnection if self.url.scheme == "https" else http.client.HTTPConnection
        client = connection(self.url.netloc, timeout=30)
        headers = {"Content-Type": "application/json"}
        try:
            client.request(method, self.url.path.rstrip("/") + path,
                           json.dumps(body).encode() if body is not None else None, headers)
            response = client.getresponse()
            raw = response.read()
            require(response.status in status, f"{method} {path}: HTTP {response.status}, expected {status}")
            if method == "DELETE":
                return
            data = json.loads(raw)
            require(isinstance(data, dict), f"{path}: expected JSON object")
            if response.status >= 400:
                require(isinstance(data.get("error"), str) and data["error"].strip(), f"{path}: missing error")
            return data
        finally:
            client.close()

    def send(self, ticks, status=200):
        data = self.request("POST", "/eval/ticks", (status,), {"ticks": ticks})
        if status == 200:
            require(type(data.get("accepted")) is int and data["accepted"] == len(ticks),
                    f"expected {len(ticks)} accepted, got {data.get('accepted')}")

    def symbol(self, name):
        return f"EVAL:{self.prefix}{name}"

    def user(self, suffix):
        user = User(self, f"stress-{self.prefix}-{suffix}")
        self.users.append(user)
        return user


class User:
    def __init__(self, engine, name):
        self.engine = engine
        self.path = "/users/" + quote(name, safe="")
        self.rules = {}
        self.expected = Counter()

    def create(self, name, symbols, condition):
        response = self.engine.request("POST", self.path + "/rules", (201,), rule(name, symbols, condition))
        identity = response["rule_id"]
        require(identity and str(identity) not in self.rules.values(), f"{self.path}: invalid or reused rule_id")
        self.rules[name] = str(identity)

    def delete(self, name):
        path = self.path + "/rules/" + quote(self.rules[name], safe="")
        self.engine.request("DELETE", path, range(200, 300))
        del self.rules[name]

    def check_rules(self):
        rows = self.engine.request("GET", self.path + "/rules", (200,))["rules"]
        require(Counter(str(row["rule_id"]) for row in rows) == Counter(self.rules.values()),
                f"{self.path}: missing, duplicate or foreign rules")

    def expect(self, name, symbol, *times):
        self.expected.update((self.rules[name], symbol, instant(stamp(ms))) for ms in times)

    def alerts(self, since=SINCE):
        path = self.path + "/alerts?" + urlencode({"since": since})
        rows = self.engine.request("GET", path, (200,))["alerts"]
        require(isinstance(rows, list), f"{path}: expected alerts list")
        return rows

    def verify(self, check_since=False):
        rows = self.alerts()
        found = Counter()
        ids = set()
        last = ""
        for row in rows:
            identity = row["alert_id"]
            require(identity and str(identity) not in ids, f"{self.path}: invalid or reused alert_id")
            ids.add(str(identity))
            detected, triggered = instant(row["detected_at"]), instant(row["triggered_at"])
            require(detected >= last and detected >= triggered, f"{self.path}: inconsistent alert times")
            require("values" in row, f"{self.path}: missing values")
            last = detected
            found[str(row["rule_id"]), row["symbol"], triggered] += 1
        if found != self.expected:
            missing, extra = self.expected - found, found - self.expected
            raise ValueError(f"{self.path}: missing={sum(missing.values())} {missing.most_common(2)}, "
                             f"extra/duplicate={sum(extra.values())} {extra.most_common(2)}")
        if check_since and rows:
            boundary = rows[len(rows) // 2]["detected_at"]
            expected = Counter(row["alert_id"] for row in rows if instant(row["detected_at"]) >= instant(boundary))
            require(Counter(row["alert_id"] for row in self.alerts(boundary)) == expected,
                    f"{self.path}: since must include detected_at == since")
            require(not self.alerts("2099-01-01T00:00:00Z"), f"{self.path}: ignored since")
        return ids


def atomicity(engine):
    user = engine.user("atomic")
    first, second = engine.symbol("A"), engine.symbol("B")
    user.create("rising", [first, second], compare(PRICE, "crosses_above", 100))
    engine.send([tick(first, 10, 99), tick(second, 20, 99)])
    engine.send([tick(first, 100, 110), tick("BTC/USD", 110, 110)], 400)
    user.verify()
    prefix = [tick(first, 40, 101), tick(second, 50, 105)]
    for bad in [tick(second, 19, 110), tick(first, 39, 111)]:
        engine.send(prefix + [bad], 400)
        user.verify()
    engine.send([tick(first, 30, 101), tick(second, 25, 102)])
    user.expect("rising", first, 30)
    user.expect("rising", second, 25)
    user.verify(check_since=True)


def edges(engine):
    owner, peer = engine.user("owner"), engine.user("peer")
    first, second = engine.symbol("C"), engine.symbol("D")
    above = compare(PRICE, "crosses_above", 100)
    below = compare(PRICE, "crosses_below", 100)
    owner.create("deep", [first, second], nested({"any": [above, below]}, 64))
    owner.create("branch", [first], {"any": [compare(PRICE, "gt", 100), compare(PRICE, "lt", 100)]})
    owner.create("wide", [first], {"any": [compare(PRICE, "gte", 200 + num) for num in range(128)] +
                                          [compare(PRICE, "lte", 99)]})
    peer.create("reverse", [first], compare({"value": 100}, "crosses_below", PRICE))
    for user in (owner, peer):
        user.check_rules()
    prices = [100, 101, 99, 98, 100, 100, 99, 101, 102, 100, 101]
    ticks = [tick(symbol, index, price) for index, value in enumerate(prices)
             for symbol, price in [(first, value), (second, 200 - value)]]
    for start in range(0, len(ticks), 3):
        engine.send(ticks[start:start + 3])
    for symbol in (first, second):
        owner.expect("deep", symbol, 1, 6, 10)
    owner.expect("branch", first, 1, 6, 10)
    owner.expect("wide", first, 2, 6)
    peer.expect("reverse", first, 1, 7, 10)
    owner.verify(check_since=True)
    peer.verify()
    peer.delete("reverse")
    peer.check_rules()
    engine.send([tick(first, 11, 100), tick(first, 12, 102)])
    owner.expect("deep", first, 12)
    owner.expect("branch", first, 12)
    owner.verify()
    require(not any(instant(row["triggered_at"]) == instant(stamp(12)) for row in peer.alerts()),
            "deleted rule still firing")


def indicators(engine):
    closes = [100, 110, 90, 120, 80, 90, 130, 110, 80, 120]
    for interval, length in [("1min", 60000), ("5min", 300000), ("1h", 3600000)]:
        user = engine.user(interval)
        symbol = engine.symbol(interval.upper())
        for name, threshold, bars in [("sma", 105, [4, 8]), ("ema", 104, [4, 7, 10]),
                                      ("rsi", 58, [4, 7, 10]), ("roc", 5, [4, 7])]:
            user.create(name, [symbol], compare(indicator(name, interval, 3), "gt", threshold))
            user.expect(name, symbol, *(bar * length for bar in bars))
        user.create("moving", [symbol], compare(PRICE, "crosses_above", indicator("sma", interval, 3)))
        user.expect("moving", symbol, 5 * length, 6 * length, 9 * length)
        for index, close in enumerate(closes):
            engine.send([tick(symbol, index * length, 250), tick(symbol, (index + 1) * length - 1, close)])
        engine.send([tick(symbol, len(closes) * length, 250)])
        user.verify()

    user = engine.user("mixed")
    symbol = engine.symbol("MIX")
    fast, slow = indicator("sma", "1min", 3), indicator("sma", "5min", 3)
    user.create("mixed", [symbol], compare(fast, "crosses_above", slow))
    prices = [price for price in (90, 100, 110, 80, 130, 70, 120) for _ in range(5)]
    engine.send([tick(symbol, minute * 60000, price) for minute, price in enumerate(prices)])
    user.expect("mixed", symbol, 22 * 60000, 32 * 60000)
    user.verify()


def restart(engine, state, path):
    user = engine.user("restart")
    symbol = engine.symbol("R")
    if state is None:
        user.create("active", [symbol], compare(PRICE, "gt", 100))
        user.create("cross", [symbol], compare(PRICE, "crosses_below", 125))
        user.create("candle", [symbol], compare(indicator("sma", "1min", 3), "gt", 100))
        engine.send([tick(symbol, 0, 90), tick(symbol, 60000, 110), tick(symbol, 120000, 130)])
    else:
        user.rules = state["rules"]
        user.check_rules()
    user.expect("active", symbol, 60000)
    ids = user.verify()
    if state is None:
        with path.open("x") as output:
            json.dump({"prefix": engine.prefix, "rules": user.rules, "ids": sorted(ids)}, output)
        return
    require(sorted(ids) == state["ids"], "alert IDs changed on restart")
    engine.send([tick(symbol, 119999, 99)], 400)
    engine.send([tick(symbol, 180000, 120), tick(symbol, 180001, 90), tick(symbol, 180002, 105)])
    user.expect("candle", symbol, 180000)
    user.expect("cross", symbol, 180000)
    user.expect("active", symbol, 180002)
    require(ids <= user.verify(), "lost original alert")


WAVE = [(0, 0), (1, 1), (2, 2), (67, 0), (68, -1), (69, -2), (70, 0), (71, 0)]
PATTERNS = [
    (compare(PRICE, "gt", 100), [1], [68]),
    (compare(PRICE, "gte", 102), [2], [69]),
    (compare(PRICE, "lt", 100), [68], [1]),
    (compare(PRICE, "lte", 98), [69], [2]),
    (compare(PRICE, "crosses_above", 100), [1], [68]),
    (compare(PRICE, "crosses_below", 100), [68], [1]),
    (nested({"any": [compare(PRICE, "gt", 100), compare(PRICE, "lt", 100)]}, 8), [1, 68], [1, 68]),
    ({"all": [compare(PRICE, "gte", 101), compare(PRICE, "lt", 102)]}, [1], [68]),
]


def load(engine, args):
    engine.send([tick(engine.symbol("PROBE"), 0, 100)])
    hot = engine.symbol("HOT")
    users = [engine.user(str(index)) for index in range(args.users)]
    count = len(users) * args.rules
    symbols = [engine.symbol(f"X{index}") for index in range(count)]
    print(f"  {len(users)} users, {count} rules on {count + 1} symbols, {args.rounds} rounds", flush=True)

    def setup(index):
        user = users[index]
        for number in range(index * args.rules, (index + 1) * args.rules):
            condition, normal, inverse = PATTERNS[number % len(PATTERNS)]
            name = f"load-{number}"
            user.create(name, [hot, symbols[number]], condition)
            cold_offsets = inverse if number % 2 else normal
            for cycle in range(args.rounds):
                user.expect(name, hot, *(cycle * 100 + offset for offset in normal))
                user.expect(name, symbols[number], *(cycle * 100 + offset for offset in cold_offsets))
        user.check_rules()

    def stream(lane):
        for cycle in range(args.rounds):
            start = cycle * 100
            if lane == 0:
                for offset, delta in WAVE:
                    yield tick(hot, start + offset, 100 + delta)
                    if offset == 2:
                        for held in range(3, 67):
                            yield tick(hot, start + held, 102)
            else:
                for offset, delta in WAVE:
                    for number in range(lane - 1, count, args.workers - 1):
                        yield tick(symbols[number], start + offset, 100 - delta if number % 2 else 100 + delta)

    def feed(lane):
        samples, batch = [], []
        for event in stream(lane):
            batch.append(event)
            if len(batch) == args.batch:
                samples.append(measure(batch))
                batch = []
        if batch:
            samples.append(measure(batch))
        return samples

    def measure(batch):
        started = time.perf_counter()
        engine.send(batch)
        return 1000 * (time.perf_counter() - started)

    with ThreadPoolExecutor(args.workers) as pool:
        list(pool.map(setup, range(args.users)))
        started = time.perf_counter()
        lanes = list(pool.map(feed, range(args.workers)))
        elapsed = time.perf_counter() - started
        samples = sorted(duration for lane in lanes for duration in lane)
        hot_samples = sorted(lanes[0])
        hot_p99 = hot_samples[math.ceil(len(hot_samples) * .99) - 1]
        ticks = args.rounds * (count * len(WAVE) + 72)
        p50, p95, p99 = [samples[math.ceil(len(samples) * fraction) - 1] for fraction in (.50, .95, .99)]
        print(f"  {ticks} ticks in {elapsed:.3f}s ({ticks / elapsed:.0f} ticks/s); {len(samples)} POSTs, "
              f"ms: p50={p50:.2f} p95={p95:.2f} p99={p99:.2f} max={samples[-1]:.2f}")
        print(f"  hot symbol: {len(hot_samples)} POSTs, p99={hot_p99:.2f} ms")
        alerts = sum(pool.map(lambda user: len(user.verify()), users))
        print(f"  {alerts} alerts matched exactly")
        if args.max_p99_ms is not None:
            require(max(p99, hot_p99) <= args.max_p99_ms, f"batch p99 exceeds {args.max_p99_ms} ms")


ERRORS = (OSError, http.client.HTTPException, ValueError, KeyError, TypeError)


def cleanup(user):
    failures = 0
    for name in list(user.rules):
        try:
            user.delete(name)
        except ERRORS:
            failures += 1
    return failures


def run(args):
    state = json.loads(args.after_restart.read_text()) if args.after_restart else None
    prefix = state["prefix"] if state is not None else secrets.token_hex(4).upper()
    engine = Engine(args.url, prefix)
    checks = {"atomic": atomicity, "edges": edges, "indicators": indicators,
              "load": lambda client: load(client, args)}
    if args.save_state or args.after_restart:
        checks = {"restart": lambda client: restart(client, state, args.save_state)}
    elif args.only:
        checks = {args.only: checks[args.only]}
    failed = False
    saved = False
    print(f"Run {prefix}", flush=True)
    try:
        for section, check in checks.items():
            try:
                check(engine)
                print(f"[PASS] {section}", flush=True)
                saved = bool(args.save_state)
            except ERRORS as error:
                print(f"[FAIL] {section}: {error}", flush=True)
                failed = True
                if isinstance(error, (OSError, http.client.HTTPException)):
                    break
    finally:
        if not saved:
            with ThreadPoolExecutor(args.workers) as pool:
                remaining = sum(pool.map(cleanup, engine.users))
            if remaining:
                print(f"[FAIL] cleanup: {remaining} rules could not be deleted")
                failed = True
    return int(failed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", type=urlsplit, default="http://127.0.0.1:8080")
    parser.add_argument("--allow-remote", action="store_true", help="allow an explicitly authorized HTTPS test server")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--only", choices=["atomic", "edges", "indicators", "load"])
    mode.add_argument("--save-state", type=Path)
    mode.add_argument("--after-restart", type=Path)
    parser.add_argument("--profile", choices=["quick", "stress"], default="quick")
    parser.add_argument("--users", type=int)
    parser.add_argument("--rules", type=int, help="rules per user")
    parser.add_argument("--rounds", type=int)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--batch", type=int, default=128)
    parser.add_argument("--max-p99-ms", type=float, help="fail if POST /eval/ticks batch p99 exceeds this")
    args = parser.parse_args()
    defaults = (200, 20, 12) if args.profile == "stress" else (4, 8, 2)
    for key, default in zip(("users", "rules", "rounds"), defaults):
        if getattr(args, key) is None:
            setattr(args, key, default)
    if min(args.users, args.rules, args.rounds, args.batch) < 1 or not 2 <= args.workers <= 64:
        parser.error("counts must be positive; use 2..64 workers")
    if args.max_p99_ms is not None and not (0 < args.max_p99_ms < math.inf):
        parser.error("--max-p99-ms must be positive and finite")
    url = args.url
    if not url.hostname or url.username is not None or url.query or url.fragment or url.scheme not in ("http", "https"):
        parser.error("expected an HTTP(S) base URL without credentials, query or fragment")
    if url.hostname not in ("127.0.0.1", "::1", "localhost") and not (args.allow_remote and url.scheme == "https"):
        parser.error("use loopback or --allow-remote with HTTPS on your own test server")
    if args.save_state and args.save_state.exists():
        parser.error("state file already exists")
    try:
        return run(args)
    except ERRORS as error:
        print(f"[FAIL] {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
