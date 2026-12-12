# Concurrent `/eval/ticks` HTTP benchmark

Run from the repository root with a local server executable. No running service, market connection, credentials or external target is needed.

```sh
bench=$(mktemp -d)
go build -buildvcs=false -o "$bench/server" ./cmd/server
go build -buildvcs=false -o "$bench/evalbench" ./cmd/evalbench
"$bench/evalbench" -server "$bench/server"
```

Each client count gets a fresh temporary SQLite directory. The driver starts the normal server with only `HOST=127.0.0.1`, `PORT=0` and `DB_PATH`, validates its announced listener and offline status, and disables proxies and redirects. It stops only its own children and removes the database directory. `-server` defaults to `bin/server`; `-timeout` covers the entire run (default `10m`).

## Workload

The defaults are `-clients 1,8,16 -total 1000 -min 200 -alerts 1 -symbols 1 -hot 0`. Each client sends `max(min, ceil(total / clients))` requests. The default cases therefore measure **1,000, 1,600 and 3,200 requests** respectively. Every request contains exactly **1,000 ticks**. No tick requests are discarded as warmup.

Each client owns one user, one `price > 100` rule and a disjoint set of `EVAL:` symbols. All JSON bodies are built before timing. Each batch contains 500 pairs: `100` re-arms the rule, then `99` holds it false or `101` fires it. The default has one rise on the final tick of every batch. Market time advances by 1 ms per tick, including across requests. Clients never write to each other's symbols.

```sh
# Small smoke run, not a tail-latency estimate
"$bench/evalbench" -server "$bench/server" -total 32 -min 4

# Denser alerts, wider rules, 80% of pairs reserved for the first symbol
"$bench/evalbench" -server "$bench/server" -alerts 10 -symbols 20 -hot 80
```

`-alerts` selects 0–500 evenly spaced rises per batch; 0 is a no-alert control. `-symbols` selects 1–500 symbols per client. `-hot` reserves the first 0–99% of pairs for symbol zero; the rest rotate over **all** symbols, including zero, and must cover each at least once. Client counts must be distinct and in 1–64. Cases are capped at 8,192 requests and 2,000,000 alerts. Budget about 80 KiB per prebuilt request (250 MiB for 3,200 requests), plus the server, receipts and the largest user's inbox. Reduce `-total` and `-min` for memory-constrained or very dense runs.

## Reading the evidence

- Rule registration warms a separate HTTP keep-alive connection for each client. A barrier releases all clients together. Each sends its next POST only after checking the previous HTTP 200 response through EOF, including `accepted == 1000`. There are no application retries. A failed or partial acknowledgment invalidates the case.
- `request_us` gives pooled nearest-rank p50, p95, p99 and max in **microseconds per HTTP batch**, from local request construction through response decode and close. `requests/s` and `ticks/s` divide the total acknowledged work by wall time from release through the last client finishing. These are closed-loop loopback results, not per-tick latency, WebSocket latency or open-loop capacity.
- Outside the timer, the driver checks `/status` counters and every user's complete alert inbox, then confirms `SIGKILL` and restarts the server on the same files. It checks the restored rule and symbol counts and matches every event by owner, rule ID, symbol, trigger time and price. Empty or reused alert IDs, changed IDs or detection timestamps, duplicate events, missing alerts and extras fail the run. The recovered child exits gracefully. This checks acknowledged writes after draining, not a crash during an in-flight batch or power loss.
- Only successful recovery produces a latency line. Compare runs with identical hardware, builds, storage, concurrency, symbol distribution and alert density. Run `go test -race ./cmd/evalbench` for local checks; use non-race builds for timings.
