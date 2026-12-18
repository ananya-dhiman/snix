#!/usr/bin/env bash
# E3: snix vs kube-proxy over the same 4 backend pods, one of them slow.
#
#   ./e3.sh <cpu of the slow pod> <runs>     e.g. ./e3.sh 300m 3
#   1000m leaves it at full speed (the control: what does snix cost?)
#
# The slow pod is throttled while running (in-place resize), not started
# slow: the backend calibrates its CPU work at startup, so a pod born slow
# would do less work instead of taking longer. The two paths alternate
# within each run, so drift on the machine hits both alike.
set -euo pipefail
cd "$(dirname "$0")"
CPU=${1:-300m} RUNS=${2:-3} RATE=${RATE:-300}
K="kubectl --context kind-snix -n snix"

resize() { # pod, cpu. Request and limit together: a request may not exceed its limit.
  local req=250m; [ "${2%m}" -lt 250 ] && req=$2
  $K patch pod "$1" --subresource resize -p \
    "{\"spec\":{\"containers\":[{\"name\":\"backend\",\"resources\":{\"requests\":{\"cpu\":\"$req\"},\"limits\":{\"cpu\":\"$2\"}}}]}}" >/dev/null
}
cleanup() { # always leave the cluster as backend.yaml describes it
  $K delete pod loadgen --ignore-not-found --now >/dev/null 2>&1 || true
  $K delete -f backend-l4.yaml --ignore-not-found >/dev/null || true
  [ -n "${SLOW:-}" ] && $K delete pod "$SLOW" --wait=false >/dev/null || true
  $K apply -f backend.yaml >/dev/null
}
trap cleanup EXIT

run() { # label, url
  local t; t=$(date -u +%FT%TZ)
  $K run loadgen --image=snix-loadgen:dev --image-pull-policy=Never --restart=Never -- \
    -url "$2" -routes "/cheap=80,/expensive=20" -rate "$RATE" -settle 10s -d 30s >/dev/null
  $K wait pod/loadgen --for=jsonpath='{.status.phase}'=Succeeded --timeout=120s >/dev/null
  local out; out=$($K logs loadgen); $K delete pod loadgen --now >/dev/null
  local share; share=$(for p in $PODS; do echo "$p $($K logs "$p" --since-time="$t" | grep -o 'served=[0-9]*' | cut -d= -f2 | paste -sd+ | sed 's/^$/0/')"; done |
    while read -r p e; do echo "$p $((e))"; done | awk -v s="$SLOW" '{t+=$2; if($1==s) x=$2} END{printf "%.0f%%", t?100*x/t:0}')
  printf '%-11s %s  %s  slow pod got %s, ready=%s\n' "$1" \
    "$(grep 'answered  ' <<<"$out" | grep -o 'p50=.*')" "$(grep -o '[0-9]* no-response.*' <<<"$out")" "$share" \
    "$($K get pod "$SLOW" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')"
  sleep 5
}

$K apply -f backend-l4.yaml >/dev/null
$K scale deployment/backend --replicas=4 >/dev/null
$K rollout status deployment/backend --timeout=120s >/dev/null
PODS=$($K get pods -l app=backend --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}')
SLOW=${PODS%% *}
resize "$SLOW" "$CPU"; sleep 8
echo "slow pod: $SLOW at $($K get pod "$SLOW" -o jsonpath='{.status.containerStatuses[0].resources.limits.cpu}') CPU, the other 3 at 1; $RATE req/s"
for i in $(seq "$RUNS"); do
  echo "run $i"
  run kube-proxy http://backend-l4:8080
  run snix       http://snix:8090
done
