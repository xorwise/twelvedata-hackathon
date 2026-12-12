# Durable alert storage benchmark

This standalone Go module compares **storage only** on macOS and Linux. It uses
the checkout's rule compiler and repository via `replace ... => ../..`. It does
not start the server, contact a feed, import real data or require credentials.

From the repository root:

```sh
export GOCACHE="$PWD/.cache/go-build"
go -C bench/storage run . -small 100 -spikes 10
go -C bench/storage test -race ./...
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go -C bench/storage build \
  -buildvcs=false -trimpath -o "$PWD/.cache/storagebench-linux-amd64" .
```

The first command uses the defaults. For a smoke test use `-small 2 -spikes 1`.
`-engine` accepts `all`, `sqlite`, `bbolt` or `pebble`. Use `-dir /existing/path`
on the filesystem you want to measure; the system temp directory may be tmpfs.
Each run creates a private temporary directory and removes it on return, including
handled errors. `-timeout` defaults to 10 minutes for the worker processes combined.
Only the binary is needed on the target machine. Run it from a writable environment
that allows spawning and killing its own children.

## Input and layout

The parent builds **one** synthetic source database using `repository.Open`,
`Init`, `Begin` and `Write.Stream`. It compiles 100,000 distinct price gates on
`EVAL:HOT`, assigning consecutive thresholds to 1,000 owners round-robin. It
selects all eight alert fields in insertion order. `details` is opaque, including
for packed rows: the benchmark never guesses how the current encoder works.
`engine.Apply` with no registered rules produces a real, distinct price-only
symbol snapshot for each transaction. The parent reads its raw `snapshots.body`.
The source database and fixture preparation are outside the measurements.

Each engine gets an empty database, one writer and the same phases in this order:

| Phase | Payload per transaction | Repetitions |
| --- | --- | --- |
| `single` | One firing for one owner | `-small` |
| `small` | One firing, then eight after rearming, as in `cmd/hotbench` | `-small` |
| `block` | The first physical owner block of the hot event, not the whole event | `-small` |
| `spike` | All 100,000 firings, in however many blocks `Stream` produced | `-spikes` |

Repeated templates keep the original bytes, amount and detection lag. They receive
new increasing physical IDs and deterministic event timestamps. `block` is an
isolated write shape, not a complete simulation of a price move. Every transaction
also replaces the symbol snapshot atomically with the alert writes.

- **SQLite:** production `repository.Open` (WAL, `synchronous=FULL` checked),
  `repository.Init`, the actual `alerts` table and `inbox(owner, detected, id)`
  index. Prepared statements are reused, with explicit IDs for matched replay.
- **bbolt v1.5.1:** default synchronous `Update`, one bucket.
- **Pebble v2.1.7:** WAL enabled, one batch committed with `pebble.Sync`.

Both KV stores use the same covering key `a | owner | NUL | detected | id` and
value `triggered | amount | rule_id | NUL | symbol | NUL | details`. Integers are
eight-byte big-endian; generated identifiers contain no NUL and times are positive.
The snapshot uses `s | symbol`. Neither KV layout maintains a second ID index;
this comparison does not imply feature parity with SQL or cover all server queries.

## Reading the results

Standard output is JSON Lines, one record per verified engine. Diagnostics go to
stderr. A failed operation or mismatch exits nonzero. Compare only runs with the
same fixture hashes, counts, build settings and filesystem conditions.

- `commits` measures from transaction/batch creation through all writes and the
  synchronous commit, including driver work but excluding rule evaluation,
  application encoding, KV construction and validation. `total_ms` sums those
  intervals, **not** end-to-end elapsed time. Percentiles use nearest rank; for
  ten spikes p95 is the maximum. Use more samples to study tails.
- `owner_reads` measures one full ordered inbox materialization per owner after
  writes, including copying the stored bytes, but not unpacking receipts, JSON,
  HTTP or hashing. This is a warm, serial workload; inbox sizes differ by owner.
- Before acknowledging readiness, the writer compares all ordered owner reads
  **and** a separate full scan against the source. It checks block count, sum of
  `amount`, SHA-256 over all length-framed row fields in `(owner, detected, id)`
  order, and SHA-256 of the final checkpoint. This catches missing, duplicated,
  reordered and changed stored content, not semantic bugs in the source encoder.
- The parent sends `SIGKILL` to that still-open writer and checks the exit signal.
  `disk_after_kill` sums regular-file lengths and allocated blocks (including WAL,
  auxiliary files and preallocation) before reopening. This is a point-in-time
  footprint, not write amplification or compacted size.
- A fresh process reopens the store and checks the checkpoint.
  `restart_to_checkpoint_ms` includes process startup and the readiness message;
  `reopen_and_checkpoint_ms` measures the database open/setup and checkpoint read
  inside that process. `recovery_verify_ms` separately times a full ordered
  rescan. `verified_before_and_after_kill` is emitted only after both passes agree.

This tests recovery **after acknowledged writes**, not interruption mid-commit,
power loss or a cold page cache. The engines' sync options need not map to the
same physical guarantees on every OS, filesystem or device. Background compaction,
WAL checkpoints, caching and garbage collection can affect timings. There is no
forced flush or compaction before the kill. The benchmark does not measure rule
registration, rule restoration, concurrent API traffic or application throughput.
