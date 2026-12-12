"""Append harder cases to the organizers' JSON without modifying their files."""

import argparse
import json
import sys
from pathlib import Path


PRICE = {"price": {}}


def compare(left, op, right):
    return {"left": left, "op": op, "right": right if isinstance(right, dict) else {"value": right}}


def indicator(name, interval, period):
    return {"indicator": {"name": name, "interval": interval, "time_period": period}}


def nested(condition, depth):
    for level in range(depth):
        if level % 2:
            condition = {"all": [compare(PRICE, "gt", 0), condition]}
        else:
            condition = {"any": [compare(PRICE, "lt", 0), condition]}
    return condition


def rule(name, symbols, condition):
    return {"name": name, "symbols": symbols, "condition": condition}


def extend(cases, snapshot):
    for identity, title, leaf, status in [
        ("XV01", "64 levels of alternating all/any", compare(PRICE, "lte", 10), 201),
        ("XV02", "Invalid operator at depth 64", compare(PRICE, "equal", 10), 400),
        ("XV03", "Missing left at depth 64", {"op": "gt", "right": PRICE}, 400),
        ("XV04", "Unknown operand on the right", compare(PRICE, "gt", {"bid": {}}), 400),
        ("XV05", "Unsupported interval on the right",
         compare(PRICE, "gt", indicator("sma", "13min", 3)), 400),
    ]:
        cases["validation"].append({"id": identity, "description": title, "expect_status": status,
                                    "body": rule(identity, ["EVAL:VALIDATION"], nested(leaf, 64))})

    symbols = ["BTC/USD", "ETH/USD", "EUR/USD"]
    for identity, title, condition, count in [
        ("XS01", "One alert per symbol, not per true branch",
         {"any": [nested(compare(PRICE, "gt", 0), 32), compare(PRICE, "gte", 0)]}, len(symbols)),
        ("XS02", "No crossing from a missing previous price",
         nested(compare({"value": 0}, "crosses_below", PRICE), 32), 0),
    ]:
        cases["stream"].append({"id": identity, "description": title, "expected_count": count,
                                "rule": rule(identity, symbols, condition)})

    def backtest(identity, title, symbols, condition, matches, days=30):
        expected = []
        for symbol in symbols:
            rows = snapshot["candles"][symbol][-(days + 1):]
            if len(rows) != days + 1 or rows[-1]["date"] != snapshot["windows"][symbol]["to"]:
                raise ValueError(f"Incomplete snapshot for {symbol}")
            active = False
            for index, (prev, curr) in enumerate(zip(rows, rows[1:])):
                hit = matches(symbol, prev, curr)
                if index == 0 and hit:
                    raise ValueError(f"{identity} depends on first-day semantics for {symbol}")
                if hit and not active:
                    expected.append({"symbol": symbol, "date": curr["date"]})
                active = hit
        section = "fundamentals" if identity.startswith("XF") else "daily"
        cases[section].append({"id": identity, "description": title, "days": days, "expected": expected,
                               "rule": rule(identity, symbols, condition)})

    stocks = ["AAPL", "MSFT", "SPY"]
    sma = indicator("sma", "1day", 20)
    rsi = indicator("rsi", "1day", 14)
    below = compare(sma, "crosses_above", PRICE)

    def drops(prev, curr):
        return prev["close"] >= prev["sma_20"] and curr["close"] < curr["sma_20"]

    backtest("XD01", "Moving left operand, previous values on both sides", stocks, nested(below, 16),
             lambda symbol, prev, curr: drops(prev, curr))
    backtest("XD02", "One rule spanning US and calendar-day windows", stocks + symbols + ["GBP/USD"],
             {"any": [{"all": [compare(rsi, "lt", 25), compare(PRICE, "lt", sma)]},
                      {"all": [compare(rsi, "gt", 58), compare(PRICE, "gt", sma)]}]},
             lambda symbol, prev, curr: (curr["rsi_14"] < 25 and curr["close"] < curr["sma_20"])
             or (curr["rsi_14"] > 58 and curr["close"] > curr["sma_20"]))
    backtest("XD03", "Short window with pre-window indicator warmup", stocks,
             compare({"value": 44}, "crosses_above", rsi),
             lambda symbol, prev, curr: prev["rsi_14"] >= 44 > curr["rsi_14"], days=7)
    prior = {"field": "earnings.earnings.1.surprise_prc"}
    latest = {"field": "earnings.earnings.0.surprise_prc"}
    backtest("XF01", "Second report gates a moving crossing", stocks,
             {"all": [compare(prior, "gt", 10), compare(prior, "gt", latest), below]},
             lambda symbol, prev, curr: symbol in snapshot["earnings"] and drops(prev, curr)
             and snapshot["earnings"][symbol]["earnings"][1]["surprise_prc"] >
             max(10, snapshot["earnings"][symbol]["earnings"][0]["surprise_prc"]))
    backtest("XF02", "Missing report is false, not zero; sibling branch still works", stocks,
             {"any": [compare({"field": "earnings.earnings.999.surprise_prc"}, "lte", 0),
                      {"all": [compare(rsi, "lt", 46), below]}]},
             lambda symbol, prev, curr: curr["rsi_14"] < 46 and drops(prev, curr))
    return cases


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="Path to hackathon-backend/evals")
    directory = parser.parse_args().directory
    original = json.loads((directory / "public_cases.json").read_text())
    candles = json.loads((directory / "public_candles.json").read_text())
    json.dump(extend(original, candles), sys.stdout, indent=2)
    print()
