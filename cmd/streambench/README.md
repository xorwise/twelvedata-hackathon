# Stream benchmark

From the repository root, build the normal server (`make build`) or pass a local executable with `-server`. No credentials, external provider, or existing service are used. Only the opt-in mixed workload calls the child server's synthetic `/eval/ticks` endpoint.

```sh
go run ./cmd/streambench
go run ./cmd/streambench -profile peer -rate 20000 -burst 200
go run ./cmd/streambench -profile peer -rate 20000 -burst 200 -probe 1ms
go run ./cmd/streambench -profile stress
go run ./cmd/streambench -profile stress -rate 0 -readers 0
```

The tool registers rules over HTTP, restarts the server with a loopback WebSocket feed and a private SQLite database, waits for acknowledged subscriptions, then streams bursts alongside bounded inbox reads. A final offline restart verifies every persisted inbox. The child processes use ephemeral loopback ports and an explicit environment, not the caller's provider settings. The default deadline covers all three phases: 90 seconds plus any requested soak duration.

## Fixed cycles (default)

Each cycle has 20 rounds. Each round visits every symbol once, then sends 20 additional quotes per hot symbol (the first 10%). Per-symbol millisecond stamps repeat in pairs. Constant rules fire only on the first quote. All other rules fire on each planned rise. `-cycles`, `-rate`, `-burst` and `-readers` control the workload. Rate is an average target; the first burst starts immediately. Increase `-timeout` when pacing a large volume slowly.

- **Peer:** 600 WebSocket symbols × 6 rules = 3,600 rules across 200 users. Each symbol has six distinct owners, one constant rule and five rising-edge rules. Each user has 18 rules. Two cycles mean 72,000 frames and 6,600 alerts (600 + 2 × 3,000). Defaults: 200 frames per burst, no inbox readers and no periodic `/status` requests during sends. Use a server build that limits subscriptions to 500 only with a real provider key. The keyless loopback fixture needs no override; the benchmark waits for both subscription batches before sending.
- **Stress:** 200 users, 10,000 rules and 500 symbols. One in ten rules stays true. Two cycles mean 60,000 frames and 19,000 alerts. Defaults: 2,000 frames per burst, two readers and 1 ms probes.

- **Correctness:** independently planned events are keyed by user, rule, symbol, exact trigger time and price. Duplicate events and reused alert IDs are errors. Stream failures, late ticks, lost receipts or incomplete drain also fail the run.
- **Whole-run latency:** source time is taken immediately before writing each WebSocket frame, not from its synthetic market timestamp. `detected_at` precedes commit. The server exposes committed tick counts, not individual commit timestamps. For each alert, the lower bound is the later of detection and the start of the last `/status` probe that had not committed its frame. The upper bound is the end of the first probe that had. `send_to_commit_lower_us` and `send_to_commit_upper_us` report nearest-rank percentiles across **all** verified alerts. The upper bound includes polling and HTTP overhead.
- **Probe overhead:** `-probe 0` checks progress only after the final send, then every 10 ms until drained. Early alerts may have bounds as wide as the run itself. To tighten bounds in a separate run, use `-probe 1ms` (quick and stress default) or another interval ≥1 ms. A final send triggers an immediate check even with a long interval. Frequent probes add server work; do not treat the quiet run's upper bound as measured commit latency.
- **Server windows:** `ingress_to_commit_us` covers the last 4,096 WebSocket **ticks**. When the server exposes `alert_ingress_to_commit_us`, it covers the last 4,096 actual WebSocket **alerts**: five alerts from one tick contribute five samples, a tick without alerts contributes none. Both measure server ingress through commit, not generator send time. `last` is the sample count, possibly smaller than 4,096. At drain the tool checks the alert count against `min(4096, committed alerts − EVAL alerts)`, allowing a recheck for non-atomic counters. Older servers without the alert metric omit that line.
- **Throughput and CPU:** elapsed time spans the first send through observing the last commit. Drain starts at the last send. CPU is user plus system time of the streaming server process, including restore, subscription and shutdown, excluding the generator, rule creation and post-restart verification.

## Mixed soak (opt-in)

Use a private build to avoid replacing an existing executable. Start small; increase the rate in separate runs.

```sh
benchdir=$(mktemp -d)
go build -buildvcs=false -o "$benchdir/server" ./cmd/server
go build -buildvcs=false -o "$benchdir/bench" ./cmd/streambench
"$benchdir/bench" -server "$benchdir/server" -soak 2s -rate 1200 -sample 500ms -writers 2 -eval-rate 8 -tail-burst 341
"$benchdir/bench" -server "$benchdir/server" -profile stress -soak 3m -rate 5000 -burst 50 \
  -readers 4 -writers 2 -eval-rate 20 -sample 5s -tail-burst 15000 -timeout 6m
```

`-soak 1s` through `-soak 1h` replaces `-cycles` on any profile. It uses `-sample` instead of `-probe`. The paced phase sends `floor(seconds × rate)` WebSocket frames using the same skew, repeated timestamps and edge pattern, including partial cycles. `-rate` is 1–100,000 frames/s, not a measured capacity. The default burst is `max(1, rate/100)` frames. The first burst is immediate; late producers catch up against the original clock rather than dropping work. Choose a burst much smaller than the run volume. An explicit `-timeout` must exceed `-soak` and allow setup, backlog, tail and verification.

Each of `-writers` (default 2, range 0–16) adds a separate user, rule and `EVAL:BENCHxx` symbol, never a WebSocket subscription. Each writer submits `floor(seconds × eval-rate)` sequential HTTP batches (default 10/s per writer, range 1–1,000). A batch sends 90 then 110 across 100, requires `accepted=2`, and generates exactly one alert. Writers overlap one another and the stream. Set `-writers 0` for a stream-only control. `-readers` continues polling the stream users with `limit=8`.

### Reading the results

- `sample` lines are cumulative snapshots at readiness, every `-sample` (default 1s, minimum 100ms), and each drain. `sent` and `received` are WebSocket frames; `eval_acks` counts HTTP batches. `committed` includes **both** sources: at drain it must equal `received + 2 × eval_acks`. In-flight counters aren't sampled atomically. `queue` is the current WebSocket queue depth; `queue_high_water` is the server's process-wide high water, not reset for the tail.
- `alert_ingress_to_commit_p99_us` appears in samples once the server reports WebSocket alerts. Each phase prints the available server windows at drain. Both can span phases and exclude EVAL traffic.
- `rss_kib` samples only the streaming server PID, via `/proc/<pid>/status` on Linux or `/bin/ps` on Darwin. `sampled_peak_rss_kib` may miss short spikes. `stream_process_peak_rss_kib` is the OS high water (`ru_maxrss`, converted to KiB) over the whole child lifetime, including startup and shutdown. Unavailable measurements show `n/a`, not zero. Sampling adds overhead; these are neither heap nor generator measurements.
- The paced phase ends when all WebSocket receipts, combined commits and EVAL responses are accounted for and the queue is empty. `drain` starts when all producers finish (including the last HTTP response). `observed_ws_frames/s` divides the paced WebSocket volume by wall time through drain. `-tail-burst` optionally sends 1–1,000,000 **additional unpaced** frames only after that drain, without EVAL writers. Its separate elapsed and drain times describe burst recovery, **not steady-state capacity**. Check queue/backlog and RSS trends over longer paced runs. `ingress_to_commit_us` covers the server's rolling last 4,096 WebSocket ticks, potentially spanning both phases; no per-frame latency history is retained.
- The generator reuses a frame buffer, tracks one expected event sequence per rule and decodes each restarted inbox one row at a time. It checks restored rule count, exact per-rule event order, owner, symbol, trigger timestamp, price, nonempty IDs, adjacent ID repeats and aggregate alert count. Unlike fixed cycles it does not retain a global ID set or compute send-to-detect bounds. Disk usage and verification time still grow with alert count; plan space and deadline accordingly. For the 2s example expect 2,741 WebSocket frames, 32 HTTP acknowledgements, 2,805 committed ticks and 493 alerts after restart.
