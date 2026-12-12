"""Check real UTC-minute quotas with a local exchange, a disposable database and the production server."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit

from check_crash import request
from check_engine import start


class Exchange(ThreadingHTTPServer):
    def __init__(self, throttle):
        super().__init__(("127.0.0.1", 0), Handler)
        self.lock = threading.Lock()
        self.calls = Counter()
        self.minutes = Counter()
        self.throttle = throttle
        self.rejected = None
        self.date = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()

    def answer(self, target):
        url = urlsplit(target)
        symbol = parse_qs(url.query)["symbol"][0]
        with self.lock:
            minute = int(time.time() // 60)
            self.minutes[minute] += 1
            if self.throttle and self.rejected is None:
                self.rejected = minute
                return 429, {"status": "error", "code": 429}
            self.calls[url.path, symbol] += 1
        if url.path == "/time_series":
            return 200, {"meta": {"type": "Common Stock"}, "values": [{"datetime": self.date, "close": "101.75"}]}
        if url.path == "/statistics":
            return 200, {"valuations_metrics": {"trailing_pe": "12.25"}}
        return 404, {"status": "error", "code": 404}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        assert self.headers.get("Authorization") is None
        status, response = self.server.answer(self.path)
        data = json.dumps(response).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def wait_for(predicate, deadline, reason):
    while not predicate():
        if time.monotonic() > deadline:
            raise RuntimeError(reason)
        time.sleep(0.1)


def run(args, folder, exchange):
    database = folder / "engine.sqlite"
    env = dict(PATH=os.environ["PATH"], HOST="127.0.0.1", PORT="0",
               TD_REST_URL=f"http://127.0.0.1:{exchange.server_port}", DB_PATH=str(database), NO_PROXY="*")
    symbols = [f"LAB{index:05}" for index in range(args.symbols)]
    owners = {f"desk{pos}": symbols[pos % args.shards::args.shards] for pos in range(args.users)}
    total = sum(map(len, owners.values()))
    thresholds = {owner: 13 + index / len(owners) for index, owner in enumerate(owners)}

    def create(owner):
        condition = {"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 100}},
                             {"left": {"field": "statistics.valuations_metrics.trailing_pe"}, "op": "lt", "right": {"value": thresholds[owner]}}]}
        body = {"name": "Daily value screen", "symbols": owners[owner], "condition": condition}
        return request(base, "POST", f"/users/{owner}/rules", body, expected=201)["rule_id"]

    def verify(owner):
        alerts = request(base, "GET", f"/users/{owner}/alerts")["alerts"]
        assert sorted(item["symbol"] for item in alerts) == owners[owner], owner
        for item in alerts:
            assert item["rule_id"] == ids[owner] and item["triggered_at"] == exchange.date + "T00:00:00Z"
            assert item["values"]["price"] == 101.75
            assert item["values"]["current"]["statistics.valuations_metrics.trailing_pe"] == 12.25
            assert item["values"]["condition"]["all"][1]["right"]["value"] == thresholds[owner]
        history = request(base, "GET", f"/users/{owner}/rules/{ids[owner]}/backtest?days=30")["alerts"]
        assert sorted((item["symbol"], item["triggered_at"]) for item in history) == [(symbol, exchange.date) for symbol in owners[owner]]

    if exchange.throttle and time.time() % 60 > 52:
        time.sleep(60 - time.time() % 60 + 0.1)
    began = time.monotonic()
    server, base = start(env)
    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            ids = dict(zip(owners, pool.map(create, owners)))
            print(f"{args.users} users, {args.symbols} distinct instruments, {total} rule-symbol pairs", flush=True)
            if exchange.throttle:
                def blocked():
                    credits = request(base, "GET", "/status")["credits"]
                    return credits["throttled"] and not credits["active"]

                wait_for(blocked, began + 6, "429 not observed before restart")
                count = sum(exchange.minutes.values())
                server.kill()
                server.wait(timeout=10)
                server, base = start(env)
                time.sleep(0.4)
                assert blocked() and sum(exchange.minutes.values()) == count
                print(f"429 survived SIGKILL: no retries in blocked minute after {count} in-flight requests", flush=True)
            observer = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
            try:
                previous = -1
                deadline = began + 150 + 60 * (2 * args.symbols // 610)
                while True:
                    committed = observer.execute("SELECT count(*) FROM alerts").fetchone()[0]
                    if previous != committed:
                        previous = committed
                        print(f"{time.monotonic()-began:.1f}s: {committed}/{total} committed, {list(exchange.minutes.values())} calls/minute", flush=True)
                    if committed >= total:
                        break
                    assert time.monotonic() < deadline, "universe did not converge"
                    time.sleep(1)
            finally:
                observer.close()
            assert committed == total
            list(pool.map(verify, owners))
            status = request(base, "GET", "/status")
            assert not status["worker_errors"] and not status["credits"]["cache_errors"], status
            expected = Counter((endpoint, symbol) for endpoint in ["/time_series", "/statistics"] for symbol in symbols)
            assert exchange.calls == expected, (sum((expected-exchange.calls).values()), sum((exchange.calls-expected).values()))
            assert max(exchange.minutes.values()) <= 610
            print(f"PASS in {time.monotonic()-began:.1f}s: {total} alerts + {total} backtest hits, {len(expected)} unique successful REST calls, "
                  f"{status['credits']['cache_hits']} cache hits, {status['credits']['coalesced']} shared requests, "
                  f"highest UTC minute {max(exchange.minutes.values())}/610", flush=True)
    finally:
        server.terminate()
        server.wait(timeout=15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--users", type=int, default=200)
    parser.add_argument("--symbols", type=int, default=2048)
    parser.add_argument("--shards", type=int, default=20)
    parser.add_argument("--skip-429", action="store_true")
    options = parser.parse_args()
    assert 1 <= options.shards <= min(options.symbols, options.users)
    with tempfile.TemporaryDirectory() as directory, Exchange(not options.skip_429) as fixture:
        threading.Thread(target=fixture.serve_forever, daemon=True).start()
        try:
            run(options, Path(directory), fixture)
        finally:
            fixture.shutdown()
