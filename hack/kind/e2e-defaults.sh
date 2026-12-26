#!/usr/bin/env bash
# The collector as the chart installs it by default, on a disposable kind cluster: health on, the ClickHouse address, database,
# user Secret and every other value untouched. Only what a release must set is set (showback.url, the image built here).
#
#   kind: Kyverno and the alert-provider CRDs (the default values render a policy and Alerts),
#         krateo-system: ClickHouse (the chart's default Service name; the collector's own user with its two grants; database
#         cmp), showback, the collector
#         alice: a tenant namespace with a synced keystone-api Service, so there is a health window to write
#
# Proves: the pod becomes Ready, health rows arrive as the collector's own user in two windows, and no container restarted.
# No reader credential exists, so the rows say Unknown: what is under test is the program's wiring, not OpenStack.
#   SRC=<dir>  build the image from another checkout    KEEP=1  keep the cluster
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
SRC=${SRC:-$ROOT}
CLUSTER=${CLUSTER:-cmpuc-defaults}
WORK=${WORK:-$ROOT/hack/.work/defaults}
mkdir -p "$WORK"
KCFG="$WORK/kind.kubeconfig"
SHOWBACK_VERSION=0.1.3
ALERT_CRDS_VERSION=0.2.56
KYVERNO_CHART=3.9.2
NS=krateo-system
CHSVC=krateo-clickstack-clickhouse-clickhouse-headless
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
die() { fail "$*"; echo "passed $PASS, failed $FAIL"; exit 1; }
step() { echo; echo "== $*"; }
k() { kubectl --kubeconfig "$KCFG" "$@"; }
h() { helm --kubeconfig "$KCFG" "$@"; }
CH() { k -n $NS exec deploy/clickhouse -- clickhouse-client -q "$1"; }
cleanup() {
  if [ "${KEEP:-0}" != 1 ]; then kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; rm -f "$KCFG"; fi
}
trap cleanup EXIT

step "0. cluster and image"
kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 180s >/dev/null 2>&1 || die "kind cluster"
docker build -q -t cmp-usage-collector:kind-proof "$SRC" >/dev/null || die "image build"
kind load docker-image cmp-usage-collector:kind-proof --name "$CLUSTER" >/dev/null || die "image load"
pass "cluster up, image built from $SRC and loaded"

step "1. what the platform provides: Kyverno, the Alert CRD, ClickHouse, showback"
h install alert-provider-crds oci://ghcr.io/krateo-platformops/charts/alert-provider-crds --version $ALERT_CRDS_VERSION -n default >/dev/null || die "alert-provider CRDs"
h upgrade --install kyverno kyverno --repo https://kyverno.github.io/kyverno/ --version $KYVERNO_CHART -n kyverno --create-namespace --wait --timeout 8m >/dev/null || die "Kyverno install"
bash "$ROOT/hack/wait-kyverno-ready.sh" kubectl --kubeconfig "$KCFG" || die "Kyverno does not serve"
k create ns $NS >/dev/null || die "namespace"
CHPW=$(head -c 18 /dev/urandom | base64 | tr -dc 'A-Za-z0-9') # throwaway, never on disk
CHHASH=$(printf %s "$CHPW" | sha256sum | awk '{print $1}')
k -n $NS create secret generic clickhouse-usage-collector-credentials --from-literal=username=usage_collector --from-literal="password=$CHPW" >/dev/null || die "Secret"
cat <<EOF | k apply -f - >/dev/null || die "ClickHouse manifests"
apiVersion: v1
kind: ConfigMap
metadata: {name: clickhouse-users, namespace: $NS}
data:
  cmp-usage-collector.xml: |
    <clickhouse><users><usage_collector>
      <password_sha256_hex>$CHHASH</password_sha256_hex>
      <networks><ip>::/0</ip></networks><profile>default</profile><quota>default</quota>
      <grants><query>GRANT INSERT, CREATE TABLE ON cmp.health_records</query></grants>
    </usage_collector></users></clickhouse>
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: clickhouse, namespace: $NS}
spec:
  selector: {matchLabels: {app: clickhouse}}
  template:
    metadata: {labels: {app: clickhouse}}
    spec:
      containers:
        - name: clickhouse
          image: clickhouse/clickhouse-server:26.11.25.11-alpine@sha256:a0e767d4da1247655e5a57ff43aa0b98744e5b71ee1d42847bd4984943458f81
          env: [{name: CLICKHOUSE_SKIP_USER_SETUP, value: "1"}]
          readinessProbe: {httpGet: {path: /ping, port: 8123}}
          volumeMounts: [{name: users, mountPath: /etc/clickhouse-server/users.d/cmp-usage-collector.xml, subPath: cmp-usage-collector.xml}]
      volumes: [{name: users, configMap: {name: clickhouse-users}}]
---
apiVersion: v1
kind: Service
metadata: {name: clickhouse, namespace: $NS}
spec: {selector: {app: clickhouse}, ports: [{name: tcp, port: 9000}]}
---
apiVersion: v1
kind: Service
metadata: {name: $CHSVC, namespace: $NS}
spec: {clusterIP: None, selector: {app: clickhouse}, ports: [{name: http, port: 8123}]}
EOF
k -n $NS rollout status deploy/clickhouse --timeout=600s >/dev/null || die "ClickHouse not ready"
CH 'CREATE DATABASE IF NOT EXISTS cmp' || die "database cmp" # the platform creates it with the user
h install showback oci://ghcr.io/krateo-platformops/charts/showback --version $SHOWBACK_VERSION -n $NS \
  --set clickhouse.address=clickhouse.$NS.svc:9000 --wait --timeout 10m >/dev/null || die "showback"
pass "Kyverno, Alert CRD, ClickHouse (database cmp, the collector's user) and showback are up"

step "2. one tenant namespace with a synced keystone-api Service"
k create ns alice >/dev/null && k label ns alice krateo.io/tenant=true krateo.io/tenant-user=alice >/dev/null || die "tenant namespace"
k -n alice create service clusterip keystone-api-synced --tcp=5000:5000 >/dev/null || die "Service"
# The labels and annotations a synced child Service carries (internal/discovery).
k -n alice label service keystone-api-synced vcluster.loft.sh/managed-by=child >/dev/null &&
  k -n alice annotate service keystone-api-synced vcluster.loft.sh/object-name=keystone-api vcluster.loft.sh/object-namespace=openstack >/dev/null || die "Service metadata"
pass "tenant alice"

step "3. the collector from its chart, default values"
rm -rf "$WORK/chart" && cp -r "$ROOT/helm/cmp-usage-collector" "$WORK/chart"
sed -i.bak 's/CHART_VERSION/0.0.0-kind/g' "$WORK/chart/Chart.yaml" "$WORK/chart/values.yaml" && rm -f "$WORK/chart/"*.bak
h install cmp-usage-collector "$WORK/chart" -n $NS --set showback.url=http://showback.$NS.svc:8080 \
  --set image.repository=cmp-usage-collector --set image.tag=kind-proof >/dev/null || die "chart install"
if k -n $NS rollout status deploy/cmp-usage-collector --timeout=180s >/dev/null; then pass "the pod is Ready"; else fail "the pod is not Ready"; fi

step "4. health rows arrive, in two windows, as the collector's own user"
windows=0
for _ in $(seq 1 48); do
  windows=$(CH "SELECT uniqExact(toStartOfMinute(checked_at)) FROM cmp.health_records WHERE tenant='alice'" 2>/dev/null || echo 0)
  [ "${windows:-0}" -ge 2 ] && break
  sleep 5
done
[ "${windows:-0}" -ge 2 ] && pass "health rows of tenant alice in $windows windows" || fail "health rows in ${windows:-0} windows after 4 minutes, want 2"
CH "SELECT component, status, count() FROM cmp.health_records WHERE tenant='alice' GROUP BY component, status ORDER BY component" 2>/dev/null
CH "SYSTEM FLUSH LOGS" >/dev/null 2>&1
own=$(CH "SELECT count() FROM system.query_log WHERE type='QueryFinish' AND user='usage_collector' AND query LIKE 'INSERT INTO cmp.health_records%'" 2>/dev/null)
[ "${own:-0}" -ge 1 ] && pass "$own inserts ran as usage_collector" || fail "no insert as usage_collector"

step "5. no restart, no panic"
r=$(k -n $NS get pods -l app.kubernetes.io/component=collector -o jsonpath='{.items[*].status.containerStatuses[*].restartCount}')
[ "$r" = 0 ] && pass "0 restarts" || fail "restart count: '$r'"
k -n $NS logs deploy/cmp-usage-collector >"$WORK/collector.log" 2>&1
k -n $NS logs deploy/cmp-usage-collector --previous >>"$WORK/collector.log" 2>/dev/null
grep -q 'health emission started' "$WORK/collector.log" && pass "the health loop started" || fail "no start line of the health loop"
grep -q '^panic:' "$WORK/collector.log" && fail "the log has a panic" || pass "no panic in the log"

echo; echo "passed $PASS, failed $FAIL"
[ "$FAIL" -eq 0 ] || { grep -m1 -A12 '^panic:' "$WORK/collector.log" | cut -c1-300; tail -n 15 "$WORK/collector.log" | cut -c1-300; }
[ "$FAIL" -eq 0 ]
