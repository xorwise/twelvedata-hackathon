# Compound HTTP benchmark

Run from the repository root on macOS or Linux. Use a private build of the normal Latch executable, not an existing service.

```sh
bench=$(mktemp -d)
go build -buildvcs=false -o "$bench/server" ./cmd/server
go build -buildvcs=false -o "$bench/heavybench" ./cmd/heavybench
"$bench/heavybench" -server "$bench/server"

# Same prices, owners and alert volume; change only the number of distinct conditions.
for plans in 50 10000; do
  "$bench/heavybench" -server "$bench/server" -users 200 -rules 10000 -plans "$plans" -requests 128 -batch 4 -fanouts 4 -sidecars 2
done

go test -race ./cmd/heavybench -args -heavybench-server "$bench/server"
go vet ./cmd/heavybench
golangci-lint run ./cmd/heavybench
```

Each run creates a private temporary directory and disk SQLite database. The child receives only `HOST=127.0.0.1`, `PORT=0` and `DB_PATH`. The driver checks the announced listener and offline mode, uses no proxy or redirect, kills only its child and removes the database directory. Choose a disk-backed `TMPDIR` if the system temp directory is in memory. No feed, keys, remote targets or database queries are needed. Without the explicit test flag the tests need no listener.

## Workload

- Defaults: `-server bin/server -users 200 -rules 1000 -plans 0 -requests 128 -batch 4 -fanouts 4 -sidecars 2 -timeout 10m`. `-rules` counts **all compound subscriptions**, not subscriptions per user. Owners rotate. `-plans 0` means distinct thresholds; `-plans 1` shares one condition. Each sidecar adds one simple rule to an existing owner.
- All compound rules watch `EVAL:HEAVY`. Each has 38 nodes, including 25 comparisons, using SMA, EMA, RSI, ROC, MACD and upper Bollinger bands at **each** of `1min`, `5min` and `1h`. Nested `all`/`any` branches check studies before the final price condition. Thresholds start at 110 and increase by 1/1024 per plan. Names remain distinct even when conditions are shared.
- Warmup sends 1,080 quotes over 360 hours at minutes 0, 3 and 55, in chunks of at most 128. This supplies three different closed-candle series, including at least 350 closed hourly candles before measurement. No warmup quote fires.
- Timed quotes advance one minute each. Prices normally vary from 92 to 106. In evenly spaced fanout requests, the last two quotes are 121 and 122: every rule fires once, then holds. The next low quote rearms it. Use `-fanouts 0` for a no-mass-firing control or `-sidecars 0` for a single writer.
- Each wave writes one heavy POST, releases the sidecars via `httptrace.WroteRequest`, then waits for **all** acknowledgements. Each sidecar uses a separate warmed connection and its own `EVAL:SIDE…` symbol, sending `[100,101]` against `price > 100` for one durable alert. `sidecar_overlaps` counts requests started before the corresponding heavy response finished; it does not prove server-side ordering.

Bounds: 1–10,000 rules, 1–4,096 waves of 3–128 heavy ticks, 0–16 sidecars and 0–64 fanouts (at most one per wave). Maximum 131,072 heavy ticks, 100,000 heavy alerts and 2,000 possible heavy alerts per owner including the recovery probe. The pressure example writes 40,000 compound alerts with roughly 330 MB of evidence plus 256 small alerts; allow extra disk for the database and WAL. Run separately, without competing benchmarks.

## What a successful run establishes

The driver checks HTTP status, complete JSON through EOF, accepted counts and `/status` counters including groups, indicators and commits. No application retries. It reads every owner's entire inbox before `SIGKILL`. After reopening the same files, it checks restored rules, repeats the final quote, rearms at 99 and crosses only the lowest threshold after two hourly boundaries. It verifies all old and new alerts, including the updated indicator state.

The oracle uses only the standard library. It resamples closed candles from quote history and computes study values from scratch. The price range keeps the warmed study branches true: even the worst ROC exceeds −25%, and the upper band is below 155. A low-to-high transition therefore determines the expected event set independently of Latch. Checks cover owner, rule, symbol, exact trigger time and price, name, full condition, ordered comparison trace, both complete operand maps (absolute tolerance `1e-10` for studies only), nonzero detection time and globally unique alert IDs. SHA-256 per event also checks that original receipts and evidence survive unchanged. This tests recovery after acknowledged writes, not power loss or a crash during an in-flight batch.

`request_us` gives nearest-rank p50/p95/p99/max per HTTP request from construction through response decode and close, including server commit. `plain` and `fanout` split by wave; four fanout samples are not a tail estimate. Rates use the whole timed wall interval including wave synchronization, excluding setup, payload generation, verification and restart. `commit_time` is the server's aggregate `commit_ns` delta, not the request latency. Shared commits are allowed. CPU and peak RSS cover each child lifetime, including inbox reads. Storage sizes are file lengths, not cumulative I/O. Compare plain waves across plan counts for evaluation cost and sidecar latency during mass writes for head-of-line blocking; this is a closed-loop loopback test, not open-loop capacity or live-feed latency.
