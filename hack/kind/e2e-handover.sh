#!/usr/bin/env bash
# The kind proof of a rollout across a window boundary: two sandbox meters (the real host-meter binary) run against a real
# kube-apiserver and take one Lease; the holder is stopped with SIGTERM in the middle of a one-minute window, the standby takes
# over, and a fake showback records what is posted. The window the handover fell in must have exactly two pieces (one per holder,
# distinct record ids), they must not overlap, and they must add up to the value of the whole window except for the seconds nobody
# held the lease, and each piece carries the lease epoch of its holder (the successor's higher: showback fences billing by it). Nothing is written to disk but the logs of the run.
#
#   usage: ~/krateo/heavy.sh bash hack/kind/e2e-handover.sh        (KEEP=1 keeps the cluster)
set -uo pipefail
# The samplers run in UTC, as their pods do: the window checks below parse the piece times as "...Z" (a workstation zone prints +01:00).
export TZ=UTC

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-handover-e2e}
WORK=${WORK:-$ROOT/hack/.work/handover}
mkdir -p "$WORK"
KCFG="$WORK/kind.kubeconfig"
LOG="$WORK/showback.jsonl"
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $*"; }
k() { kubectl --kubeconfig "$KCFG" "$@"; }
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done
  if [ "${KEEP:-0}" != 1 ]; then kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; rm -f "$KCFG"; fi
}
trap cleanup EXIT INT TERM
command -v jq >/dev/null || { echo "jq is required"; exit 1; }
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then echo "cluster $CLUSTER already exists and is not ours: not touching it"; exit 1; fi

step "0. cluster, binaries, fake showback"
kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 120s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
(cd "$ROOT" && go build -trimpath -o "$WORK/host-meter" ./cmd/host-meter && go build -trimpath -o "$WORK/fake-showback" ./hack/fake-showback) || { fail "go build"; exit 1; }
"$WORK/fake-showback" -addr 127.0.0.1:18083 -log "$LOG" 2>"$WORK/fake-showback.err" &
PIDS+=($!)
pass "cluster and binaries up"

step "1. a sandbox run namespace with one pod (100m, 128Mi), and the namespace of the lease"
k create namespace hv-lease >/dev/null
k create namespace hv-run >/dev/null
k label namespace hv-run krateo.io/sandbox-run-id=r1 krateo.io/sandbox-blueprint=bpx >/dev/null
k annotate namespace hv-run krateo.io/tenant-username=sandbox-test >/dev/null
k apply -n hv-run -f - >/dev/null <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: probe
spec:
  containers:
    - name: c
      image: registry.k8s.io/pause:3.10.2@sha256:f548e0e8e3dc1896ca956272154dde3314e8cc4fde0a57577ee9fa1c63f5baf4
      resources:
        requests: {cpu: 100m, memory: 128Mi}
YAML
k wait -n hv-run --for=condition=Ready pod/probe --timeout=180s >/dev/null && pass "the pod runs" || { fail "pod not ready"; exit 1; }

meter() { # name, metrics port
  env KUBECONFIG="$KCFG" \
    CMP_USAGE_COLLECTOR_SHOWBACK_URL=http://127.0.0.1:18083 \
    CMP_USAGE_COLLECTOR_ORG=o CMP_USAGE_COLLECTOR_HOST_METER_INTERVAL=1m CMP_USAGE_COLLECTOR_HOST_METER_TICK=5s \
    CMP_USAGE_COLLECTOR_HOST_METER_GRACE=5s CMP_USAGE_COLLECTOR_HOST_METER_METRICS_ADDR=127.0.0.1:"$2" \
    CMP_USAGE_COLLECTOR_LEASE_NAME=hv CMP_USAGE_COLLECTOR_LEASE_NAMESPACE=hv-lease CMP_USAGE_COLLECTOR_LEASE_IDENTITY="$1" \
    CMP_USAGE_COLLECTOR_LEASE_DURATION=6s CMP_USAGE_COLLECTOR_LEASE_RENEW_DEADLINE=4s CMP_USAGE_COLLECTOR_LEASE_RETRY_PERIOD=1s \
    "$WORK/host-meter" sandbox --showback-token-file "" >"$WORK/$1.log" 2>&1 &
  echo $!
}
waitlog() { # file pattern seconds
  for _ in $(seq 1 "$3"); do grep -q "$2" "$1" 2>/dev/null && return 0; sleep 1; done
  return 1
}

step "2. one holder, one standby: the standby does not sample"
A=$(meter a 18091); PIDS+=("$A")
waitlog "$WORK/a.log" "lease acquired" 60 && pass "a took the lease" || { fail "a never held the lease"; exit 1; }
B=$(meter b 18092); PIDS+=("$B")
sleep 10
grep -q "lease acquired" "$WORK/b.log" && fail "b holds the lease while a does" || pass "b stands by"
grep -q "sandbox read failed" "$WORK/b.log" && fail "b sampled" || pass "b did not sample"

step "3. SIGTERM a in the middle of a window"
# Wait until a has held a window from its start: the minute boundary M, then 15 s into it.
now=$(date +%s); M=$(( (now / 60 + 1) * 60 ))
[ $(( M - now )) -lt 20 ] && M=$(( M + 60 ))
while [ "$(date +%s)" -lt $(( M + 15 )) ]; do sleep 1; done
kill -TERM "$A"
for _ in $(seq 1 60); do kill -0 "$A" 2>/dev/null || break; sleep 1; done
kill -0 "$A" 2>/dev/null && fail "a did not exit" || pass "a exited"
grep -q "releasing the lease" "$WORK/a.log" && pass "a handed over before releasing" || fail "a did not log the hand-over"
waitlog "$WORK/b.log" "lease acquired" 30 && pass "b took the lease" || fail "b did not take over"
grep "lease acquired" "$WORK/b.log" | head -1 | cut -c1-300

step "4. b closes the window; its pieces and a's"
WS=$(date -u -d "@$M" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$M" +%Y-%m-%dT%H:%M:%SZ)
while [ "$(date +%s)" -lt $(( M + 60 + 25 )) ]; do sleep 1; done
rows=$(jq -c --arg ws "$WS" 'select(.status==202) | .records[] | select(.metric=="compute.cpu" and .windowStart==$ws)' "$LOG")
n=$(printf '%s\n' "$rows" | grep -c .)
[ "$n" -eq 2 ] && pass "two pieces of the window $WS (one per holder)" || { fail "$n pieces of the window $WS, want 2"; printf '%s\n' "$rows" | cut -c1-300; }
ids=$(printf '%s\n' "$rows" | jq -r .recordId | sort -u | wc -l)
[ "$ids" -eq 2 ] && pass "distinct record ids" || fail "record ids collide"
sum=$(printf '%s\n' "$rows" | jq -s 'map(.quantity) | add')
# The pod requests 100m for the whole window; nothing may be counted twice, and the shortfall is the seconds nobody held the lease
# (at most the lease duration and one tick, of 60 s).
awk -v s="$sum" 'BEGIN { exit !(s <= 0.1 + 1e-6 && s >= 0.1 * (60 - 14) / 60) }' && pass "pieces sum to $sum of 0.1 (the handover is the only shortfall)" || fail "pieces sum to $sum, want 0.1 less the handover"
WE=$(date -u -d "@$((M + 60))" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$((M + 60))" +%Y-%m-%dT%H:%M:%SZ)
# A piece that starts with its window has no piece_start, one that ends with it has no piece_end.
overlap=$(printf '%s\n' "$rows" | jq -s --arg ws "$WS" --arg we "$WE" '[.[] | {s: ((.piece_start // $ws) | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601), e: ((.piece_end // $we) | sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601)}] | sort_by(.s) | if length == 2 then (.[0].e > .[1].s) else true end')
[ "$overlap" = false ] && pass "the pieces do not overlap" || fail "the pieces overlap or lack their span: $overlap"

step "4b. the lease epoch: every piece carries it, the successor's is higher, and it is the Lease's leaseTransitions"
eps=$(printf '%s\n' "$rows" | jq -s 'map(.piece_epoch) | sort')
printf '%s\n' "$rows" | jq -e 'has("piece_epoch")' >/dev/null && pass "every piece carries piece_epoch ($eps)" || fail "a piece without piece_epoch: $eps"
printf '%s\n' "$rows" | jq -s -e 'map(.piece_epoch) | (.[0] != .[1])' >/dev/null && pass "the two holders have different epochs" || fail "the two pieces have the same epoch: $eps"
newest=$(printf '%s\n' "$rows" | jq -s 'map(.piece_epoch) | max')
lt=$(k get lease -n hv-lease hv -o jsonpath='{.spec.leaseTransitions}')
[ "$newest" = "$lt" ] && pass "the newest epoch ($newest) is the Lease's leaseTransitions" || fail "newest epoch $newest, leaseTransitions $lt"
older=$(printf '%s\n' "$rows" | jq -s 'sort_by(.piece_start // "") | .[0].piece_epoch')
[ "$older" -lt "$newest" ] 2>/dev/null && pass "the piece of the earlier holder (a) has the lower epoch" || fail "epoch order: a=$older newest=$newest"
# The other series of the same window carry the epoch of their holder too.
all=$(jq -c --arg ws "$WS" 'select(.status==202) | .records[] | select(.windowStart==$ws and (has("piece_epoch")|not))' "$LOG" | wc -l | tr -d ' ')
[ "$all" -eq 0 ] && pass "no record of the window lacks its epoch" || fail "$all records of the window lack piece_epoch"
# The epoch is only comparable within one Lease, and a recreated Lease restarts it: every piece names its Lease and the Lease's creation time.
created=$(k get lease -n hv-lease hv -o jsonpath='{.metadata.creationTimestamp}'); created=$(date -u -j -f '%Y-%m-%dT%H:%M:%SZ' "$created" +%s 2>/dev/null || date -u -d "$created" +%s)
named=$(printf '%s\n' "$rows" | jq -s --argjson c "$created" 'all(.[]; .piece_lease == "hv-lease/hv" and .piece_lease_at == $c)')
[ "$named" = true ] && pass "every piece names its Lease (hv-lease/hv) and its creation ($created)" || fail "a piece does not name its Lease and creation: $(printf '%s\n' "$rows" | jq -c '[.piece_lease, .piece_lease_at]' | tr '\n' ' ')"

step "5. stop b: the lease is released"
kill -TERM "$B"; for _ in $(seq 1 60); do kill -0 "$B" 2>/dev/null || break; sleep 1; done
h=$(k get lease -n hv-lease hv -o jsonpath='{.spec.holderIdentity}')
[ -z "$h" ] && pass "the lease is free" || fail "the lease is still held by $h"

echo; echo "passed $PASS, failed $FAIL"
if [ "$FAIL" -ne 0 ]; then for f in a b; do echo "--- $f.log"; tail -n 30 "$WORK/$f.log" | cut -c1-300; done; fi
[ "$FAIL" -eq 0 ]
