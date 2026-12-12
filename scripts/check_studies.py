"""Compare closed-candle stream studies, decisions and persisted alerts to batch vectors."""

from collections import defaultdict, namedtuple
from datetime import datetime, timedelta
from itertools import groupby
import math
import os
from pathlib import Path
from statistics import fmean, pstdev
import tempfile

from check_crash import request
from check_engine import start


SYMBOL = "EVAL:STUDIES"
USER = "/users/studies"
PRICE = {"price": {}}
Expected = namedtuple("Expected", "tick previous current match fired")


def smooth(values, period, weight=None):
    if len(values) < period:
        return []
    alpha = weight if weight is not None else 2 / (period + 1)
    result = [fmean(values[:period])]
    for value in values[period:]:
        result.append((1 - alpha) * result[-1] + alpha * value)
    return result


def series(closes, spec):
    name = spec["name"]
    if name == "macd":
        fast = spec.get("fast_period", 12)
        slow = spec.get("slow_period", 26)
        signal = spec.get("signal_period", 9)
        short = smooth(closes[slow - fast:], fast)
        long = smooth(closes, slow)
        line = [quick - delayed for quick, delayed in zip(short, long)]
        average = smooth(line, signal)
        line = line[signal - 1:]
        if spec.get("output") == "macd_signal":
            return average
        if spec.get("output") == "macd_hist":
            return [value - level for value, level in zip(line, average)]
        return line

    period = spec.get("time_period", 20) if name == "bbands" else spec["time_period"]
    if name == "ema":
        return smooth(closes, period)
    if name == "roc":
        return [100 * (end / start - 1) for start, end in zip(closes, closes[period:])]
    if name == "rsi":
        changes = [end - start for start, end in zip(closes, closes[1:])]
        gains = smooth([max(change, 0) for change in changes], period, 1 / period)
        moves = smooth([abs(change) for change in changes], period, 1 / period)
        return [100 * gain / move if move else 0 for gain, move in zip(gains, moves)]

    windows = [closes[end - period:end] for end in range(period, len(closes) + 1)]
    if name == "sma":
        return list(map(fmean, windows))
    assert name == "bbands"
    if spec.get("ma_type") == "EMA":
        centers = smooth(closes, period)
    elif spec.get("ma_type") == "WMA":
        weights = range(1, period + 1)
        centers = [sum(price * weight for price, weight in zip(window, weights)) / sum(weights) for window in windows]
    else:
        centers = list(map(fmean, windows))
    direction = {"upper_band": 1, "middle_band": 0, "lower_band": -1}[spec.get("output", "upper_band")]
    return [center + direction * spec.get("sd", 2) * pstdev(window) for center, window in zip(centers, windows)]


def bucket(tick, interval):
    instant = datetime.fromisoformat(tick["timestamp"][:-1])
    width = {"1min": 1, "5min": 5, "1h": 60}[interval]
    return instant.replace(minute=instant.minute // width * width, second=0, microsecond=0).isoformat() + "Z"


def vector(ticks, operand):
    if "value" in operand:
        return [operand["value"]] * len(ticks)
    if "price" in operand:
        return [tick["price"] for tick in ticks]
    spec = operand["indicator"]
    bars = [list(group) for _, group in groupby(ticks, lambda tick: bucket(tick, spec["interval"]))]
    results = series([bar[-1]["price"] for bar in bars[:-1]], spec)
    aligned = [None] * (len(bars) - len(results)) + results
    return [value for bar, value in zip(bars, aligned) for _ in bar]


def predict(ticks, condition, start):
    left = vector(ticks, condition["left"])
    right = vector(ticks, condition["right"])
    previous = (None, None)
    active = False
    for index in range(start, len(ticks)):
        current = left[index], right[index]
        match = False
        if None not in current:
            if condition["op"] == "gt":
                match = current[0] > current[1]
            elif None not in previous and condition["op"] == "crosses_above":
                match = previous[0] <= previous[1] and current[0] > current[1]
            elif None not in previous and condition["op"] == "crosses_below":
                match = previous[0] >= previous[1] and current[0] < current[1]
        yield Expected(ticks[index], previous, current, match, match and not active)
        previous, active = current, match


def study(name, interval="1min", **params):
    return {"indicator": dict(name=name, interval=interval, **params)}


def cases():
    for name, period, threshold in [("ema", 7, 100), ("roc", 5, 0), ("sma", 11, 100), ("rsi", 8, 50)]:
        yield name, study(name, time_period=period), "gt", {"value": threshold}
    for interval, macd, bands in [
        ("1min", {}, {}),
        ("5min", dict(fast_period=4, slow_period=9, signal_period=4), dict(time_period=7, sd=1.5, ma_type="EMA")),
        ("1h", dict(fast_period=2, slow_period=5, signal_period=3), dict(time_period=4, sd=2.25, ma_type="WMA")),
    ]:
        line = study("macd", interval, **macd)
        signal = study("macd", interval, output="macd_signal", **macd)
        histogram = study("macd", interval, output="macd_hist", **macd)
        yield f"line {interval}", line, "crosses_above", signal
        yield f"histogram {interval}", histogram, "gt", {"value": 0}
        yield f"upper {interval}", PRICE, "crosses_above", study("bbands", interval, output="upper_band", **bands)
        yield f"lower {interval}", PRICE, "crosses_below", study("bbands", interval, output="lower_band", **bands)
        yield f"middle {interval}", study("bbands", interval, output="middle_band", **bands), "gt", {"value": 70}
        yield f"default {interval}", study("bbands", interval, sd=0.5, time_period=4), "gt", PRICE
    yield "mixed", study("ema", time_period=7), "crosses_below", study("bbands", "5min", time_period=6, output="middle_band")
    params = dict(fast_period=4, slow_period=9, signal_period=4, output="macd_signal")
    yield "mixed MACD", study("macd", "1min", **params), "crosses_above", study("macd", "5min", **params)


def fixture():
    ticks = []
    cuts = [0]
    minutes = [hour * 60 + offset for hour in range(16) for offset in (0, 1, 4, 5, 11, 59)]
    for index, minute in enumerate(minutes):
        start = datetime(2026, 12, 10, 23) + timedelta(minutes=minute)
        close = round(100 + 10 * math.sin(index * 0.47) + 6 * math.cos(index * 0.19), 3)
        stamp = start.isoformat() + ".123Z"
        ticks.append(dict(symbol=SYMBOL, timestamp=stamp, price=140 if index % 2 else 60))
        if index == 28:
            ticks.append(dict(symbol=SYMBOL, timestamp=stamp, price=140))
            cuts.append(len(ticks))
            ticks.extend(dict(symbol=SYMBOL, timestamp=stamp, price=price) for price in (140, 60, 145))
        end = start + timedelta(seconds=59)
        ticks.append(dict(symbol=SYMBOL, timestamp=end.isoformat() + ".987Z", price=close))
        if index == 71:
            cuts.append(len(ticks))
    return ticks, cuts + [len(ticks)]


def verify_values(values, row, context):
    test, = values["tests"]
    assert values["price"] == row.tick["price"] and test["match"] is row.match, context
    for phase, pair in [("previous", row.previous), ("current", row.current)]:
        for side, expected in zip(("left", "right"), pair):
            actual = values[phase][test[side]]
            if expected is None or actual is None:
                ok = expected is actual
            else:
                ok = math.isclose(actual, expected, rel_tol=1e-11, abs_tol=1e-10)
            assert ok, f"{context}: {phase} {test[side]}: got {actual}, expected {expected}"


def verify(base, rules, begin, end, history):
    alerts = request(base, "GET", USER + "/alerts")["alerts"]
    assert alerts[:len(history)] == history, "previously acknowledged alerts changed"
    assert len({alert["alert_id"] for alert in alerts}) == len(alerts), "duplicate alert ID"
    inbox = defaultdict(list)
    for alert in alerts:
        assert alert["rule_id"] in rules and alert["symbol"] == SYMBOL, alert
        inbox[alert["rule_id"]].append(alert)
    for rule_id, (name, start, rows, studies) in rules.items():
        trace = request(base, "GET", f"{USER}/rules/{rule_id}/trace?limit=256")
        assert trace["symbol"] == SYMBOL and trace["observed"] == end - start, name
        last = rows[end - start - 1]
        assert len(trace["studies"]) == len(studies), name
        for snapshot, (slot, interval) in zip(trace["studies"], studies):
            assert snapshot["ready"] is (last.current[slot] is not None), (name, snapshot)
            assert snapshot["open_time"] == bucket(last.tick, interval), (name, snapshot)
            assert snapshot["provisional_close"] == last.tick["price"], (name, snapshot)
        assert len(trace["frames"]) == end - begin, (name, begin, end)
        for frame, row in zip(trace["frames"], rows[begin - start:end - start]):
            context = f"{name} {row.tick}"
            assert all(frame[key] == value for key, value in row.tick.items()), context
            assert frame["match"] is row.match and frame["fired"] is row.fired, context
            verify_values(frame["values"], row, context)
        events = [row for row in rows[:end - start] if row.fired]
        assert len(inbox[rule_id]) == len(events), (name, len(inbox[rule_id]), len(events))
        for alert, row in zip(inbox[rule_id], events):
            assert alert["triggered_at"] == row.tick["timestamp"], (name, alert["triggered_at"], row.tick)
            verify_values(alert["values"], row, f"alert {name} {row.tick}")
    return alerts


def check(folder):
    env = dict(PATH=os.environ["PATH"], HOST="127.0.0.1", PORT="0", NO_PROXY="*", DB_PATH=str(folder / "engine.sqlite"))
    ticks, cuts = fixture()
    rules = {}
    history = []
    for begin, end in zip(cuts, cuts[1:]):
        server, base = start(env)
        try:
            if not begin:
                for bad, reason in [(study("macd", fast_period=5, slow_period=5), "fast_period"),
                                    (study("bbands", sd=0), "sd"), (study("bbands", output="bad"), "output"),
                                    (study("macd", output="nonsense"), "output")]:
                    body = dict(name="invalid", symbols=[SYMBOL], condition=dict(left=bad, op="gt", right=PRICE))
                    error = request(base, "POST", USER + "/rules", body, expected=400)
                    assert reason in error["error"], error
            else:
                invalid = [ticks[end - 1], ticks[begin - 1]]
                error = request(base, "POST", "/eval/ticks", {"ticks": invalid}, expected=400)
                assert "timestamp" in error["error"], error
                verify(base, rules, begin, begin, history)
            additions = cases() if not begin else []
            if begin == cuts[1]:
                additions = [("late default", study("bbands"), "gt", {"value": 70})]
            for name, left, operator, right in additions:
                condition = dict(left=left, op=operator, right=right)
                body = dict(name=name, symbols=[SYMBOL], condition=condition)
                rule_id = request(base, "POST", USER + "/rules", body, expected=201)["rule_id"]
                rows = list(predict(ticks, condition, begin))
                assert any(row.fired for row in rows), f"fixture never exercises {name}"
                studies = [(slot, operand["indicator"]["interval"]) for slot, operand in enumerate((left, right))
                           if "indicator" in operand]
                rules[rule_id] = name, begin, rows, studies
            listing = request(base, "GET", USER + "/rules")["rules"]
            assert {rule["rule_id"] for rule in listing} == set(rules)
            result = request(base, "POST", "/eval/ticks", {"ticks": ticks[begin:end]})
            assert result == {"accepted": end - begin}, result
            history = verify(base, rules, begin, end, history)
            if end < len(ticks):
                server.kill()
                server.wait(timeout=10)
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=12)
    frames = sum(len(rows) for _, _, rows, _ in rules.values())
    print(f"PASS: {len(ticks)} ticks, {len(rules)} rules, {frames} frames, {len(history)} alerts, two SIGKILL recoveries")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(directory))
