#!/usr/bin/env bash
# Smoke test: does snix proxy traffic end to end at all?
#
# Deliberately basic. Three native backends (no Docker), the proxy with
# the adaptive limit, 10s of light open-loop load. Fails only on
# correctness, never on speed:
#   - any request that got no response at all
#   - any response that was not a 2xx
#
# No latency thresholds on purpose: CI runners are shared machines, so
# "p99 under X" would pass or fail with the neighbours. Performance is
# measured with loadgen on a quiet machine, not here.
#
# Same script in CI and locally: ./scripts/smoke.sh
set -euo pipefail

cd "$(dirname "$0")/.."
work=$(mktemp -d)
pids=()
cleanup() {
  for p in "${pids[@]}"; do kill -TERM "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

go build -o "$work/backend" ./backends
go build -o "$work/proxy" ./proxy
go build -o "$work/loadgen" ./loadgen

# Ports away from the defaults (8090/8091, 9001-9005), so a local run
# does not collide with a dev proxy or the Docker pool.
for i in 1 2 3; do
  "$work/backend" -name "b$i" -port "920$i" -route-cost "/cheap=5,/expensive=50" -workers 16 \
    > "$work/b$i.log" 2>&1 &
  pids+=($!)
done
# -shutdown-delay 0: nothing balances traffic onto this proxy, so the
# graceful-stop wait would only slow the test's own cleanup down.
"$work/proxy" -listen :18090 -admin :18091 -limit adaptive -shutdown-delay 0 \
  -backends "b1=localhost:9201,b2=localhost:9202,b3=localhost:9203" > "$work/proxy.log" 2>&1 &
pids+=($!)

# Wait for the proxy rather than sleeping a guessed amount.
curl -s --retry 30 --retry-connrefused --retry-delay 1 -o /dev/null localhost:18091/metrics

"$work/loadgen" -url http://localhost:18090 -routes "/cheap=80,/expensive=20" \
  -rate 100 -d 10s -settle 3s | tee "$work/loadgen.log"

# loadgen always exits 0, so read its verdict line:
#   answers:    997 answered, 0 no-response, statuses map[200:997]
line=$(grep '^answers:' "$work/loadgen.log")
noresp=$(sed -E 's/.* ([0-9]+) no-response.*/\1/' <<<"$line")
statuses=$(sed -E 's/.*statuses map\[(.*)\]/\1/' <<<"$line")
non2xx=$(tr ' ' '\n' <<<"$statuses" | grep -v '^2[0-9][0-9]:' | grep -c . || true)

fail=0
if [[ "$noresp" != 0 ]]; then
  echo "FAIL: $noresp requests got no response (proxy crashed or hung?)"; fail=1
fi
if [[ "$non2xx" != 0 ]]; then
  echo "FAIL: non-2xx responses on a healthy pool: $statuses"; fail=1
fi
if (( fail )); then
  echo "--- proxy log (last 40 lines) ---"; tail -40 "$work/proxy.log"
  exit 1
fi
echo "PASS: every request answered with a 2xx ($statuses)"
