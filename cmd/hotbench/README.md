# One-symbol HTTP benchmark

Run from the repository root with a local Latch binary. The default is a quick check (10 users, 1,000 rules, 100 bursts). The full command uses 1,000 users with 100 distinct thresholds each. `-rules` is the **total**, not the per-user count.

```sh
bench=$(mktemp -d)
go build -buildvcs=false -o "$bench/server" ./cmd/server
go run ./cmd/hotbench -server "$bench/server"
go run ./cmd/hotbench -server "$bench/server" -users 1000 -rules 100000 -spikes 1000 -batch 128
go run ./cmd/hotbench -server "$bench/server" -users 1000 -rules 100000 -spikes 1000 -batch 128 -fanouts 10
```

`-fanouts N` counts all mass fanouts, including the first (1–32, default 1). Omit it for the original single-fanout workload and output. Add `-descending` to register the same thresholds in reverse order without changing their owners or market inputs.

Alternatively omit `-server` to use an existing `bin/server`. `-timeout` covers the entire run (default `10m`). Each run creates and removes its own temporary SQLite directory. Only the benchmark's children are stopped. They receive just `HOST=127.0.0.1`, `PORT=0`, and `DB_PATH`. The HTTP client rejects redirects and uses no proxy. No credentials, market connections, external targets or direct database queries are involved.

## Workload and checks

1. Register `price > 100`, `price > 101`, … in ascending order via individual `POST /users/{user}/rules`, assigning owners round-robin. Require one symbol (`EVAL:HOT`), one group per rule and unique IDs. Seed at 100 separately from the timed bursts.
2. Each `POST /eval/ticks` burst shares one timestamp, advancing 1 ms between requests. Prices `101, 101, 100, 108, 108, 100` then alternate `100, 99` for the balance. Only the two rises fire: one and eight alerts, including two for the first rule at the same instant but different prices. For tiny runs the second rise crosses `min(8, rules-1)` gates.
3. Send **one tick in its own request** above the highest threshold. All rules must fire together. Before each repeat, send a single tick at 100 in a separate request to rearm every rule. The high and rearm requests each advance market time by 1 ms. The full run expects 9,000 burst alerts plus 100,000 per high: 1,009,000 alerts for `-fanouts 10`. Check accepted counts, committed counters and every owner's complete inbox before killing the first child with `SIGKILL`.
4. Restart on the same files, verify every persisted rule's ID, owner, symbol and threshold, reject a late tick, and repeat the final high at its original timestamp. Touching the highest threshold and rising again must add only one alert. Verify exact events by owner, rule, symbol, trigger time and price. Empty/reused alert IDs, changed IDs or detection timestamps, duplicates, extras and missing events fail the run. The second child exits gracefully.

Verification builds expected events and decodes one owner's inbox at a time. It keeps a SHA-256 digest of each pre-kill receipt (alert ID and detection time) in a deterministic event slot, so inbox order can change without hiding a changed receipt. Each pass also checks alert ID uniqueness across **all** owners. Keep the 1,000-owner split for large runs: peak driver memory depends on total receipts and the largest individual inbox.

## Reading the numbers

- `request_us` measures **microseconds per HTTP request**, from dispatch through JSON decode and the end of the HTTP response, including loopback and server work. A burst is a single transaction, not 128 independent latency observations. Standard phases show nearest-rank p50/p95/p99 and maximum. Singleton phases report one observation, not a tail estimate. Synthetic market timestamps are not latency clocks.
- With `-fanouts N` greater than 1, `fanout_first` reports one acknowledgement. `fanout_repeat` lists the remaining `N-1` high-tick samples in request order, with min, nearest-rank p50 and max for two or more repeats. Neither includes rearm calls. No tail percentiles or mixed high/rearm throughput are inferred from these short runs.
- Phase throughput uses elapsed wall time, including client payload preparation or validation in that loop. Requests are serial; creation requests/s equals rules/s. This measures neither concurrent capacity nor WebSocket delivery. Only use results from a successful run.
- `start_to_status` spans process launch through a successful offline status check. The second launch includes reopening SQLite and rebuilding the rule index, not the subsequent inbox scan. This is a restart after acknowledged writes, not an in-flight fault or cold-cache/power-loss test.
- CPU and peak RSS (macOS/Linux) cover each server process lifetime, not the driver or per-phase Go allocations. For separate in-process allocation measurements use `go test -run='^$' -bench='BenchmarkDispatch|BenchmarkDurable' -benchmem ./app/engine`; those workloads are not HTTP timings. Database, WAL and SHM byte counts are file lengths at phase boundaries, not cumulative I/O, allocated blocks or peak usage. Filesystem sync cost, cache state and machine load affect timings.

## Local checks

```sh
go test ./cmd/hotbench
go test -race ./cmd/hotbench
go vet ./cmd/hotbench
golangci-lint run ./cmd/hotbench
```
