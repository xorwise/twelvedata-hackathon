# Harder alert-engine evals

Run from the repository root with Python 3.8+ (standard library). Use a disposable engine and database. These checks are independent of the organizers' score.

## Synthetic ticks, no live market data

`POST /eval/ticks` is public under the revised competition contract. No credentials are sent. The default target is `http://127.0.0.1:8080`. Use `--url` for a different port; remote runs require both HTTPS and `--allow-remote` and should only target your own test deployment.

```sh
python3 evals/run_stress.py
python3 evals/run_stress.py --only load --profile stress --max-p99-ms 1000
python3 evals/run_stress.py --only load --users 16 --rules 12 --rounds 20 --workers 4 --batch 1
```

The first command runs all four sections with quick load. Use `--only` to isolate a failure:

- `atomic`: mixed synthetic and live symbols, late ticks against committed state and inside a batch, no partial alerts or advanced timestamps after rejection. A valid retry interleaves symbols in reverse global time order.
- `edges`: 64 nested levels, 129 branches, equality, consecutive crossings, branch handoff with no false gap, independent users, deletion and inclusive `since` by detection time.
- `indicators`: SMA, EMA, Wilder RSI and percentage ROC with period 3 on `1min`, `5min`, `1h`. A high opening price and a different last tick 1 ms before close expose lookahead. Also checks price crossing a moving SMA and a 1-minute SMA crossing a 5-minute SMA on the same symbol.
- `load`: all six operators, nested predicates, a shared hot symbol and one distinct symbol per rule. One worker sends the hot stream, others partition symbols so concurrent batches preserve per-symbol order. Holding a price for 64 extra ticks tests deduplication at full fan-out.

| Load profile | Users | Rules | Symbols | Ticks | Expected alerts |
| --- | ---: | ---: | ---: | ---: | ---: |
| `quick` | 4 | 32 | 33 | 656 | 144 |
| `stress` | 200 | 4,000 | 4,001 | 384,864 | 108,000 |

Defaults: 8 workers, 128 ticks per POST, 2 or 12 rounds. `--rules` is per user. Throughput covers the feed phase only. Percentiles measure wall time per HTTP batch through the `accepted` response, including connection setup, not internal tick latency. `--max-p99-ms` applies to both aggregate and hot-only p99; use `--batch 1` for individual requests. No latency threshold is imposed unless specified.

The runner compares exact multisets of `(rule_id, symbol, triggered_at)` per user, checks alert IDs and time order, and exits nonzero on failures. Run IDs isolate symbols and users. It deletes created rules on exit except when saving restart state. The API has no purge endpoint for tick state, users or alert history; reset the test database between benchmarks.

## Restart with the same database

```sh
mkdir -p .cache
python3 evals/run_stress.py --save-state .cache/restart.json
# Stop the engine abruptly and restart it against the same database.
python3 evals/run_stress.py --after-restart .cache/restart.json
```

Use a new state file per run. It stores the run prefix and IDs. The second phase checks persisted rules, old alert identity, rejection of a late tick, an active condition, a crossing from the last pre-restart price and an unfinished candle. It consumes the scenario, so don't repeat phase two on the same state. Live WebSocket recovery is a separate public check.

## Public suite plus 12 cases

`make public` runs the following cases with a temporary server and a local exchange. For manual use, point `PUBLIC` at the `evals` directory of [twelvedata/hackathon-backend](https://github.com/twelvedata/hackathon-backend) (contract revision `2e3823144cdefe625be24935c35fd06313dd95b6`). The generator leaves the runner and both JSON files untouched.

```sh
PUBLIC=../hackathon-backend/evals
mkdir -p .cache
python3 evals/extend_cases.py "$PUBLIC" > .cache/extended_cases.json
python3 "$PUBLIC/run_evals.py" --url http://127.0.0.1:8080 --cases .cache/extended_cases.json
```

Adds five deep validation cases, three daily backtests, two earnings cases and two live stream cases. The public runner uses real instruments and may consume credits. Daily and earnings expectations use `public_candles.json`, **not** today's market. The original snapshot ends on 2026-12-11. Use a matching data fixture after expiry, or pass `--only validation,crud,stream` to the public runner. Synthetic tests do not depend on these files.
