#!/usr/bin/env bash
# The collector's write path against showback's real authorization, on a disposable kind cluster:
# the collector's own showback client (hack/send-usage) sends records with a projected
# ServiceAccount token (audience showback, 3600 s), showback validates it with TokenReview.
#
#   usage: SHOWBACK_SRC=<checkout of krateo-platformops/showback with write authorization> \
#          ~/krateo/heavy.sh bash hack/kind/e2e-authz.sh
#
# Proves: mapped ServiceAccount + its source -> accepted and stored; the same ServiceAccount with
# a source it is not mapped to -> 403 (permanent refusal); a second ServiceAccount without a
# mapping -> 403; a token for another audience -> 401; a missing token file -> a retryable error
# that sends nothing. No token is printed. Showback is the local `go build` binary run from a
# hostPath, with the chart's own Deployment/env/RBAC rendered by helm template.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
SB=${SHOWBACK_SRC:?set SHOWBACK_SRC to a showback checkout}
CLUSTER=cmpuc-authz-e2e
NS=authz-e2e
WORK=${WORK:-$ROOT/hack/.work}
mkdir -p "$WORK"
KCFG="$WORK/authz.kubeconfig"
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
diag() { k -n $NS get pods -o wide; k -n $NS describe pods -l app.kubernetes.io/name=showback | tail -40; k -n $NS logs deploy/sb-showback --tail=30; }
step() { echo; echo "== $*"; }
k() { kubectl --kubeconfig "$KCFG" --context "kind-$CLUSTER" "$@"; }

docker system df
free_gb=$(( $(df -Pk "$WORK" | awk 'NR==2{print $4}') / 1048576 ))
if [ "${free_gb:-0}" -lt 10 ]; then echo "only ${free_gb}G free, need 10G: not starting"; exit 1; fi
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then echo "cluster $CLUSTER already exists and is not ours: not touching it"; exit 1; fi

CREATED=0
cleanup() {
  if [ "$CREATED" = 1 ] && [ "${KEEP:-0}" != 1 ]; then
    kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1
    rm -f "$KCFG"
  fi
}
trap cleanup EXIT INT TERM

step "0. cluster + binaries"
CREATED=1
kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 120s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
NODE="$CLUSTER-control-plane"
case "$(docker exec "$NODE" uname -m)" in aarch64 | arm64) GOARCH=arm64 ;; *) GOARCH=amd64 ;; esac
(cd "$SB" && CGO_ENABLED=0 GOOS=linux GOARCH=$GOARCH go build -trimpath -o "$WORK/showback" .) &&
  (cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH=$GOARCH go build -trimpath -o "$WORK/send-usage" ./hack/send-usage) &&
  pass "showback and send-usage built (linux/$GOARCH)" || { fail "go build"; exit 1; }
docker exec "$NODE" mkdir -p /opt/bin
docker cp "$WORK/showback" "$NODE:/opt/bin/showback" >/dev/null && docker cp "$WORK/send-usage" "$NODE:/opt/bin/send-usage" >/dev/null
docker exec "$NODE" chmod 0755 /opt/bin/showback /opt/bin/send-usage

step "1. ClickHouse, showback (chart RBAC + env), ServiceAccounts"
k create ns $NS >/dev/null
k -n $NS apply -f - >/dev/null <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata: {name: clickhouse}
spec:
  replicas: 1
  selector: {matchLabels: {app: clickhouse}}
  template:
    metadata: {labels: {app: clickhouse}}
    spec:
      containers:
        - name: clickhouse
          image: clickhouse/clickhouse-server:26.11.25.11-alpine@sha256:a0e767d4da1247655e5a57ff43aa0b98744e5b71ee1d42847bd4984943458f81
          env: [{name: CLICKHOUSE_SKIP_USER_SETUP, value: "1"}]
          ports: [{containerPort: 9000}]
---
apiVersion: v1
kind: Service
metadata: {name: clickhouse}
spec:
  selector: {app: clickhouse}
  ports: [{port: 9000}]
YAML
for sa in cmp-usage-collector intruder; do k -n $NS create sa $sa >/dev/null; done
# Exactly what the collector's docs tell the showback operator to write.
WRITERS='[{"user":"system:serviceaccount:'$NS':cmp-usage-collector","sources":["cmp-usage-collector"]}]'
CHART=$(mktemp -d)
cp -r "$SB/helm/showback" "$CHART/" && sed -i.bak 's/CHART_VERSION/0.0.0-e2e/g' "$CHART/showback/Chart.yaml" "$CHART/showback/values.yaml"
render() { helm template sb "$CHART/showback" -n $NS --set clickhouse.address=clickhouse.$NS.svc:9000 --set-json "auth.writers=$WRITERS" "$@"; }
render --show-only templates/serviceaccount.yaml | k -n $NS apply -f - >/dev/null
render --show-only templates/auth-delegator.yaml | k apply -f - >/dev/null
render --show-only templates/deployment.yaml | k -n $NS apply -f - >/dev/null
render --show-only templates/service.yaml | k -n $NS apply -f - >/dev/null
k -n $NS patch deploy sb-showback --type=json -p '[
 {"op":"replace","path":"/spec/template/spec/containers/0/image","value":"busybox:1.38.0@sha256:850f8d5ddea5167d5818f023fbbf809d9dcffc9d3c844e597e26b27b401ab7d5"},
 {"op":"add","path":"/spec/template/spec/containers/0/command","value":["/opt/bin/showback"]},
 {"op":"add","path":"/spec/template/spec/containers/0/volumeMounts","value":[{"name":"bin","mountPath":"/opt/bin"}]},
 {"op":"add","path":"/spec/template/spec/volumes","value":[{"name":"bin","hostPath":{"path":"/opt/bin","type":"Directory"}}]},
 {"op":"add","path":"/spec/template/spec/securityContext/runAsUser","value":65532}]' >/dev/null
k -n $NS rollout status deploy/clickhouse --timeout=300s >/dev/null && pass "clickhouse up" || { fail "clickhouse"; exit 1; }
k -n $NS rollout status deploy/sb-showback --timeout=300s >/dev/null && pass "showback up (enforce)" || { fail "showback"; diag; exit 1; }

step "2. sender pods with the collector's projected token volume"
# Same volume the collector chart renders: audience showback, 3600 s, path token.
sender() { # pod serviceaccount audience
  k -n $NS apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  serviceAccountName: $2
  containers:
    - name: c
      image: busybox:1.38.0@sha256:850f8d5ddea5167d5818f023fbbf809d9dcffc9d3c844e597e26b27b401ab7d5
      command: ["sleep", "3600"]
      volumeMounts:
        - {name: bin, mountPath: /opt/bin}
        - {name: tok, mountPath: /var/run/secrets/showback, readOnly: true}
  volumes:
    - {name: bin, hostPath: {path: /opt/bin, type: Directory}}
    - name: tok
      projected:
        sources:
          - serviceAccountToken: {audience: $3, expirationSeconds: 3600, path: token}
YAML
}
sender collector cmp-usage-collector showback
sender intruder intruder showback
sender wrongaud cmp-usage-collector not-showback
for p in collector intruder wrongaud; do k -n $NS wait --for=condition=Ready pod/$p --timeout=300s >/dev/null || fail "pod $p"; done

URL=http://sb-showback.$NS.svc:8080
TOK=/var/run/secrets/showback/token
send() { k -n $NS exec "$1" -- /opt/bin/send-usage -url $URL -token-file "$2" -source "$3" -resource "$4" 2>&1; }
expect() { case "$2" in *"$3"*) pass "$1 -> $3" ;; *) fail "$1: got '$2', want '$3'" ;; esac; }
CH() { k -n $NS exec deploy/clickhouse -- clickhouse-client -q "$1"; }

step "3. end to end"
expect "collector SA, its own source"      "$(send collector $TOK cmp-usage-collector ok1)" accepted
expect "collector SA, a source it lacks"   "$(send collector $TOK host-meter bad1)" "HTTP 403"
expect "collector SA, no source (default adapter)" "$(send collector $TOK '' bad2)" "HTTP 403"
expect "second SA without a mapping"       "$(send intruder $TOK cmp-usage-collector bad3)" "HTTP 403"
expect "token for another audience"        "$(send wrongaud $TOK cmp-usage-collector bad4)" "HTTP 401"
expect "missing token file: retryable, nothing sent" "$(send collector /nonexistent cmp-usage-collector bad5)" "reading the showback token"
n=$(CH "SELECT count() FROM showback.usage_records WHERE resource_id='ok1' AND source='cmp-usage-collector'" 2>&1)
[ "$n" = 1 ] && pass "the accepted record is stored with its source" || fail "ok1 rows: $n"
n=$(CH "SELECT count() FROM showback.usage_records WHERE resource_id IN ('bad1','bad2','bad3','bad4','bad5')" 2>&1)
[ "$n" = 0 ] && pass "no refused record is stored" || fail "refused rows stored: $n"
# The kubelet-rotated file is re-read per request: overwrite nothing here (projected volumes are
# read-only); the unit tests cover rotation. Resend to show a second request with the same file works.
expect "second request, same ServiceAccount" "$(send collector $TOK cmp-usage-collector ok2)" accepted

echo; echo "passed=$PASS failed=$FAIL"
[ "$FAIL" = 0 ]
