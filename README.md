<img src="web/latch.svg" width="48" height="48" alt="">

# Latch · market alerts you can replay

[Live workspace](https://38.60.202.118/) · [OpenAPI](https://38.60.202.118/openapi.json) · [Feed status](https://38.60.202.118/status)

Write a rule once, follow it across symbols and inspect the exact transition that fired it. Latch runs the HTTP API, WebSocket client, daily scheduler, SQLite store and browser workspace in one Go process. No external database, frontend build or account is required for the demo.

**Try the live deployment:** choose **Price level** under Rules, keep `BTC/USD`, set the target to `1` and create the rule. A price above the target triggers once on the first qualifying tick, not on every tick. Open **History** for the evidence and **Watch recent ticks** for the recorded market path. Delete the rule when done. The public workspace has no authentication; use a fresh, non-sensitive user ID. The opening sandbox chart is simulated even in live mode.

### Disclaimer

Open to work on LinkedIn. Currently working at Yandex. https://www.linkedin.com/in/edelshtein-mikhail

## First alert in two clicks

From the repository root on Linux or macOS, with Go 1.27.5 (see [go.mod](go.mod)):

```sh
go run ./cmd/server demo
```

Open **[127.0.0.1:8080](http://127.0.0.1:8080/)**. Choose **Try a price alert → Create rule**. On a phone, open **Rules** first. The local exchange sends a tick per second around 100. Watch the numbered marker appear in **Flight recorder**, then open the saved alert in **History** to compare previous and current values. Select **What if?**, change 100 to 110 and compare on the same recorded ticks. This changes neither the rule nor history.

The opening chart is an isolated synthetic replay, not an inbox. Saving a rule subscribes it to the demo exchange via the real WebSocket client. Click the rule for a 30-day backtest or try **Earnings surprise**. The simulator supplies sample closes, selected daily indicators, earnings and news, not real quotes or every provider endpoint. `demo` ignores provider credentials, endpoint overrides and `DB_PATH`. Ctrl+C discards its temporary database. To change port: `PORT=8081 go run ./cmd/server demo`.

## Persistent and live modes

```sh
make build
./bin/server serve                                     # persistent, no provider
TWELVE_DATA_API_KEY_FILE=/absolute/path/to/key ./bin/server serve  # live, instead
```

Choose one command after building. `make run` or `go run ./cmd/server` also starts the persistent server. Point the file variable at a **private file containing only the key**. `TWELVE_DATA_API_KEY` is a fallback; `.env` is not loaded. Do not put keys in URLs, Git, screenshots or shell history. Defaults: `HOST=127.0.0.1`, `PORT=8080`, `DB_PATH=data/latch.sqlite`. The market cache and credit ledger live next to it in `DB_PATH.market`. Keep both databases and their sidecars on persistent local storage. One process owns the files. Without a key, rules, EVAL, replay and saved history work; no market data is fetched.

**Docker alternative:** `make image` then `docker run --rm -p 127.0.0.1:8080:8080 twelvedata-hackathon:local demo`. `make container` uses a persistent volume and forwards the key environment variable if set. For a dedicated host see [systemd, nginx and certificate renewal](deploy/README.md).

**Operator checks:** `GET /healthz` checks HTTP readiness. `GET /status` shows the mode, subscriptions, queue, warm-up fallbacks, REST budget, cache, errors and separate tick- and alert-weighted latency windows. [OpenAPI 3.1](app/engine/controller/openapi.json) is served at `/openapi.json`. The public competition API requires **no authentication**, including `/eval/ticks`. User IDs partition rules and history; they are not access control. Use non-sensitive data.

## Deterministic API check

Run against a fresh server in any mode. No provider credits are needed. Reuse the same user ID in the workspace to inspect the result.

```sh
base=http://127.0.0.1:8080
curl -fsS -H 'Content-Type: application/json' "$base/users/desk/rules" -d '{
  "name":"Break above 100", "symbols":["EVAL:DEMO"],
  "condition":{"left":{"price":{}},"op":"crosses_above","right":{"value":100}}
}'
curl -fsS -H 'Content-Type: application/json' "$base/eval/ticks" -d '{"ticks":[
  {"symbol":"EVAL:DEMO","timestamp":"2026-12-12T10:00:00Z","price":100},
  {"symbol":"EVAL:DEMO","timestamp":"2026-12-12T10:00:01Z","price":101},
  {"symbol":"EVAL:DEMO","timestamp":"2026-12-12T10:00:02Z","price":102}
]}'
curl -fsS "$base/users/desk/alerts"
```

Expect `201` with `rule_id`, then `{"accepted":3}`, then one alert at `10:00:01Z`. `triggered_at` comes from the event, `detected_at` from processing. `?since=` is inclusive on detection time; results are oldest first. Deduplicate overlapping reads by `alert_id`. `?limit=100` keeps the newest 100 in that order. The UI shows those 100, newest first. Deleting a rule leaves its receipts intact.

## Rules and competition levels

All nine levels have implementations. The table describes scope, not a claim about hidden grading. The public runner scores only levels 1–3; level 2 also needs a reachable public HTTPS deployment.

| Level | Implementation and checks |
| --- | --- |
| 1 · Daily | Nested `all`/`any`, price, provider indicators, `gt`, `gte`, `lt`, `lte`, `crosses_above`, `crosses_below`. `GET /users/{user}/rules/{id}/backtest?days=30` aligns closed candles by date and reads the preceding candle for crossings. `make public` |
| 2 · Stream | Demand-driven WebSocket subscriptions, heartbeat, reconnect, per-symbol reconciliation, first-match alerts. No REST polling for live ticks. `make live-check` |
| 3 · Restart | Transactional state and alert recovery, actual process kills before and after commit. `make crash`, `make stress`, `make live-check` |
| 4 · Indicators | Incremental SMA, EMA, Wilder RSI, ROC, MACD and Bollinger bands from closed `1min`, `5min`, `1h` candles. Live `/time_series` warm-up. [Numerical conventions](app/indicator/README.md). `make studies`, `go run ./cmd/parity` (live key, up to 7 requests) |
| 5 · Scale | Per-symbol indexes, shared plans, bounded backpressure, measured durable processing. `make streambench`, `make soak`, [hot symbol](cmd/hotbench/README.md), [compound rules](cmd/heavybench/README.md) |
| 6 · Fundamentals | Numeric endpoint paths including array indexes. Missing values compare false. Current reports are reused across a historical window, not point-in-time reports. `make public` |
| 7 · Credit budget | Grouped daily refreshes, coalescing, persistent TTL cache and UTC-minute limiter. `make universe` uses a local exchange, a real minute clock, 200 owners, 2,048 symbols, HTTP 429 and a restart. Allow several minutes. |
| 8 · News and earnings | `{"news":{}}` as the entire condition watches `/press_releases`; per-symbol incremental polling, durable item identities and cursor, bounded catch-up. Earnings use `{"field":"earnings.earnings.0.surprise_prc"}`. `go test ./app/market/... ./app/engine` |
| 9 · Workspace | Multi-symbol rule builder, templates, search, paged rules, user switching, evidence, replay, recorded comparisons and backtesting. `make ui ui-scale` |

**Mode selection.** Price alone defaults to stream; use `"mode":"daily"` for close-only price rules, particularly large universes. A `1day` indicator or `field` implies daily. Price-only stream rules can also be backtested on daily closes. Mixing daily inputs with intraday indicators returns `400`. Choose an API column with `output` (e.g. `macd_signal`); defaults are `macd` and `upper_band`. Unsupported intervals and unknown outputs return a reason. The live key is limited to 500 distinct WebSocket subscriptions; daily and EVAL symbols do not consume them.

**EVAL.** Only `EVAL:` symbols accept injected ticks; they never subscribe or fetch history. They use the same event-time candle builder and rule evaluator as WebSocket ticks. A later bucket closes the previous one; empty buckets are not invented. Equal timestamps preserve input order. A per-symbol regression rejects the entire batch. `200` means checked, committed and readable. EVAL is not an idempotency protocol: a client that loses the response must reconcile rather than blindly resend.

## How it works

1. **Find the work.** [Compiler](app/rule/compile.go) builds a condition plan with interned operands. [Symbol books](app/engine/index.go) index directional price thresholds and necessary compound guards. A tick touches its own book, not all users. Identical conditions fan out to subscribers; compatible threshold variants share evaluation work. Each distinct study runs once per symbol. A subscription boundary prevents queued older ticks from triggering a new rule.
2. **Detect an edge.** A first true level fires. A crossing needs a previous observation: `≤ → >` or `≥ → <`. The root must turn false before another firing, including when two `any` branches trade places. Evidence includes operands, test results and observations. [Flight recorder](app/engine/tape.go) retains bounded process-local observations; up to 256 recent ticks can be inspected per trace. Restart clears the chart, not durable receipts.
3. **Commit once.** A serialized writer stages changed state. [SQLite WAL with FULL synchronization](app/engine/repository/sqlite.go) commits receipt blocks, sequence positions, open candles, indicator kernels and decision state atomically. Publication follows commit. An uncertain commit is checked against persisted state or fails closed. Grouping concurrent HTTP writes amortizes flushes without acknowledging unfinished work. A lost, non-replayable WebSocket event or an in-memory tick killed before commit cannot be recovered from SQLite.
4. **Share the feed.** [REST gateway](app/market/gateway/client.go) reserves a credit before sending, up to 610 per UTC minute across this instance, including background jobs. Identical inflight requests share one call; foreground work yields to refreshes. HTTP and JSON 429 pause new calls through minute rollover, including after restart. Fundamentals cache for up to 18 hours, earnings one hour. Incomplete daily data is rechecked. A cold 2,048-symbol universe takes multiple minutes: let scheduled refreshes populate the cache before broad backtests. The HTTP backtest deadline is 115 seconds including queue time.

**Boundaries.** The live queue holds 8,192 ticks and applies backpressure. History repair has a 750 ms wait budget; missing indicators cannot reliably reproduce signals during a source outage. `/status` separates provider event age from receipt-to-commit latency. Provider timestamps may be minute-aligned. The recorder, working sets and request sizes are bounded; durable alert history requires disk capacity monitoring. Run a single live engine per key for a shared budget.

## Verification

**December 12, 2026:** the organizer runner with extended cases passed 51/51 checks on a separate instance of the deployed Linux binary using real Twelve Data feeds, plus 4/4 after `SIGKILL` and restart. The runner scored levels 1–3 only (25/25 before restart, 15/15 after). The public HTTPS smoke test also verified BTC/USD, ETH/USD, EUR/USD, six live studies, an AAPL backtest with earnings and RSI, and anonymous EVAL ingestion. These results do not cover the hidden tests.

```sh
make verify           # module verification, vet, tests, smoke, demo, studies and crash recovery
make public           # pinned organizer cases + extra cases, simulated WS and recorded daily data
make race lint        # race toolchain and golangci-lint v2 built for Go 1.27+
make stress           # independent HTTP oracle, 4,000 rules and 108,000 expected alerts
make ui-setup         # optional: install Playwright + Chromium locally (Node.js and npm)
make ui ui-scale      # four viewport sizes and 3,001 rules under one owner
```

Use Make, curl and Python 3.10+ for the scripts. The first build downloads Go modules. `make public` verifies SHA-256 digests of the three organizer files it downloads. To use a trusted checkout instead, set `PUBLIC=/path/to/hackathon-backend/evals`. `make live-check` is opt-in: set the key file, expect real credit use and a separate temporary database. Reference candles end on **2026-12-11**. Live rolling windows diverge from that snapshot starting December 13 for crypto/FX and December 14 for US stocks. Use `make public` to reproduce the fixed reference later.

For a manual crash drill use **persistent** mode: start `./bin/server serve`, run `python3 evals/run_stress.py --save-state .cache/restart.json`, send `SIGKILL` to that server only, restart with the same `DB_PATH`, then run `python3 evals/run_stress.py --after-restart .cache/restart.json`. See [extended checks](evals/README.md), [stream methodology](cmd/streambench/README.md), [HTTP benchmark](cmd/evalbench/README.md) and [matched SQLite/bbolt/Pebble experiment](bench/storage/README.md).

## Feed lab

`make feed` and `make probe` in separate terminals exercise the small synthetic [JSONL fixture](fixtures/sample.jsonl) on loopback. This is a raw transport lab, not a substitute for the subscription-aware demo or live exchange.
