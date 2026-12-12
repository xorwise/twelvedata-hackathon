set -eu
log=$(mktemp)
dir=$(mktemp -d)
env -i PATH="$PATH" HOST=127.0.0.1 PORT=0 DB_PATH="$dir/smoke.sqlite" ./bin/server >"$log" 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || :; wait "$pid" 2>/dev/null || :; rm -f "$log" "$dir"/smoke.sqlite*; rmdir "$dir"' EXIT
for attempt in $(seq 1 50); do
    address=$(sed -n 's/.*"address":"\([^"]*\)".*/\1/p' "$log")
    if [ -n "$address" ]; then
        curl --noproxy '*' -fsS --max-time 3 "http://$address/healthz" | grep -Fx '{"status":"ok"}'
        curl --noproxy '*' -fsS --max-time 3 -H 'Content-Type: application/json' \
          -d '{"ticks":[{"symbol":"EVAL:SMOKE","timestamp":"2026-12-12T12:00:00Z","price":1}]}' \
          "http://$address/eval/ticks" | grep -Fx '{"accepted":1}'
        exit 0
    fi
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
done
cat "$log" >&2
exit 1
