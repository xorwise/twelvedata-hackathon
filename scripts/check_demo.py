"""Start the single-binary demo from scratch and verify the actual HTTP service."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import urllib.request

from check_engine import ROOT, start


def call(base, path, body=None, expected=200):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=8) as response:
        assert response.status == expected, (path, response.status)
        return json.load(response)


def exercise(base):
    assert call(base, "/status")["mode"] == "fixture"
    assert "/eval/ticks" in call(base, "/openapi.json")["paths"]
    with urllib.request.urlopen(base + "/", timeout=4) as response:
        assert b"/static/app.js" in response.read()
    rules = "/users/demo/rules"
    condition = {"left": {"price": {}}, "op": "gt", "right": {"value": 100}}
    rule = {"name": "Range break", "symbols": ["BTC/USD"], "condition": condition}
    live = call(base, rules, rule, 201)["rule_id"]
    synthetic = call(base, rules, dict(rule, symbols=["EVAL:CHECK"]), 201)["rule_id"]
    ticks = [{"price": price, "symbol": "EVAL:CHECK", "timestamp": f"2026-01-02T00:00:0{pos}Z"}
             for pos, price in enumerate([99, 101, 102, 99, 101])]
    assert call(base, "/eval/ticks", {"ticks": ticks}) == {"accepted": len(ticks)}
    inbox = "/users/demo/alerts"
    events = [row for row in call(base, inbox)["alerts"] if row["rule_id"] == synthetic]
    assert [row["triggered_at"] for row in events] == [ticks[pos]["timestamp"] for pos in (1, 4)]
    assert call(base, "/users/other/alerts") == {"alerts": []}
    print("PASS  HTTP, OpenAPI, user isolation and two alerts from five ticks", flush=True)
    hits = call(base, f"{rules}/{live}/backtest?days=30")["alerts"]
    assert hits and all(row["symbol"] == "BTC/USD" and row["values"]["price"] > 100 for row in hits)
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        events = [row for row in call(base, inbox)["alerts"] if row["rule_id"] == live]
        if events:
            assert events[0]["values"]["price"] > 100
            trace = call(base, f"{rules}/{live}/trace?symbol=BTC%2FUSD")
            assert any(row["fired"] for row in trace["frames"])
            print(f"PASS  Local WebSocket → saved alert → flight recorder; {len(hits)} daily backtest hits")
            return
        time.sleep(0.1)
    raise SystemExit("No synthetic WebSocket alert within 12 seconds")


def check(args, folder):
    database = folder / "persistent.sqlite"
    env = dict(PATH=os.environ["PATH"], HOST="127.0.0.1", PORT="0", DB_PATH=str(database),
               NO_PROXY="*", TMPDIR=str(folder))
    command = "serve" if args.ui_scale else "demo"
    if command == "demo":
        env.update(TWELVE_DATA_API_KEY_FILE=str(folder / "absent"), TD_REST_URL="invalid", TD_WS_URL="invalid")
    server, base = start(env, command)
    try:
        if args.ui_scale or args.ui:
            script = "check_ui_scale.cjs" if args.ui_scale else "check_ui.cjs"
            subprocess.run(["node", str(ROOT / "scripts" / script), base], timeout=120, check=True)
        else:
            exercise(base)
    finally:
        server.terminate()
        try:
            result = server.wait(timeout=18)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
            raise
    assert result == 0, f"Unexpected server exit: {result}"
    if command == "demo":
        assert not database.exists() and not list(folder.glob("latch-demo-*")), "demo storage was not isolated"
        print("PASS  Clean shutdown and temporary database cleanup")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--ui", action="store_true")
    mode.add_argument("--ui-scale", action="store_true")
    with tempfile.TemporaryDirectory() as directory:
        check(parser.parse_args(), Path(directory))
