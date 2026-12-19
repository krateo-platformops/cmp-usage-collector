#!/usr/bin/env bash
# The kind proof of cmp-usage-collector, on a disposable cluster.
#
#   parent (kind) + metrics-server + the alert-provider CRDs
#   ├─ krateo-system: ClickHouse 26.8, showback 0.1.3 (its own public chart), the collector
#   ├─ alice      (krateo.io/tenant-user=alice; onboarding shape A: namespace <user>)
#   │    └─ vcluster 0.36.0 "alice" ── child: openstack/ fake OpenStack, openrc, an IDLE nova-compute pod
#   └─ tenant-bob (krateo.io/tenant-user=bob;   onboarding shape B: tenant-<user>)
#        └─ vcluster 0.36.0 "bobvc" ── child: openstack/ fake OpenStack reporting ZERO compute,
#                                       and a nova-compute pod that burns ~1 core and holds ~700 MiB
#
# The children are REAL vclusters (loft-sh chart 0.36.0, the version the selfservice blueprint
# pins). OpenStack is a fake that ENFORCES ROLES the way the 2025.1 default policies do
# (internal/openstack/openstacktest; a reader-only token is refused on admin calls), run in each
# child as hack/fake-openstack. Children are seeded by a Job in the host namespace that uses the
# child kubeconfig in-cluster: no credential is ever written to disk or printed.
#
# No image is built or pushed (CI builds them on a release tag): the collector and the fake are
# `go build`-ed locally, copied onto the kind node and run from a hostPath in distroless.
#
# Proves: (1) first contact bootstraps a reader with the admin openrc once, stores it in the
# PARENT (reader.store.namespace), then collects with the reader only, never reading the child
# kubeconfig again (kubeconfig_reads_total stays 1); the reader's call matrix; a refused reader is
# re-bootstrapped; capacity (admin-only) is reported forbidden, not written.
# (2) records land with the parent's tenant; re-collecting does not double. (3) the host-side
# cross-check flags bob (0 reported vs a busy compute pod) and not alice; the platform Alert is
# admitted by the alert-provider CRD. (4) an unreachable child is reported, not zero-filled.
# (5) HEALTH rows land in cmp.health_records per component with the CMP tenant, written by the
# collector's OWN ClickHouse user (declared in users.d with per-table grants, as the platform
# declares users); a broken component is Critical/Warning, an expected component absent from the
# catalog is Critical, and _service is the worst; ClickHouse absent is a surfaced failure.
#
# Usage: bash hack/kind/e2e-kind.sh            (KEEP=1 keeps the cluster)
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-e2e}
WORK=${WORK:-$ROOT/hack/.work}
mkdir -p "$WORK"
KCFG="$WORK/kind.kubeconfig"
VCLUSTER_VERSION=0.36.0
SHOWBACK_VERSION=0.1.3
METRICS_SERVER_VERSION=3.13.0
ALERT_CRDS_VERSION=0.2.56
INTERVAL=${INTERVAL:-1m} # short windows so rollovers happen in minutes

PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $*"; }
T=$(printf '\t') # a tab, for the TSV rows below
k() { kubectl --kubeconfig "$KCFG" "$@"; }
h() { helm --kubeconfig "$KCFG" "$@"; }
CH() { k -n krateo-system exec deploy/clickhouse -- clickhouse-client -q "$1"; }
cleanup() {
  if [ "${KEEP:-0}" != 1 ]; then kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; rm -f "$KCFG"; fi
}
trap cleanup EXIT

step "0. cluster + binaries"
kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 120s >/dev/null 2>&1
kind get kubeconfig --name "$CLUSTER" >"$KCFG"
NODE="$CLUSTER-control-plane"
ARCH=$(docker exec "$NODE" uname -m)
case "$ARCH" in aarch64 | arm64) GOARCH=arm64 ;; *) GOARCH=amd64 ;; esac
(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH=$GOARCH go build -trimpath -ldflags "-X main.build=kind-proof" -o "$WORK/manager" . &&
  CGO_ENABLED=0 GOOS=linux GOARCH=$GOARCH go build -trimpath -o "$WORK/fake-openstack" ./hack/fake-openstack) \
  && pass "collector and fake OpenStack built (linux/$GOARCH)" || { fail "go build"; exit 1; }
docker exec "$NODE" mkdir -p /opt/cmpuc
docker cp "$WORK/manager" "$NODE:/opt/cmpuc/manager" >/dev/null && docker cp "$WORK/fake-openstack" "$NODE:/opt/cmpuc/fake-openstack" >/dev/null
docker exec "$NODE" chmod 0755 /opt/cmpuc/manager /opt/cmpuc/fake-openstack

step "1. metrics-server, alert-provider CRDs, tenant namespaces + one real vcluster each"
h status metrics-server -n kube-system >/dev/null 2>&1 || h install metrics-server metrics-server --repo https://kubernetes-sigs.github.io/metrics-server/ \
  --version $METRICS_SERVER_VERSION -n kube-system --set 'args={--kubelet-insecure-tls}' --wait --timeout 5m >/dev/null
k -n kube-system rollout status deploy/metrics-server --timeout=180s >/dev/null && pass "metrics-server $METRICS_SERVER_VERSION up" || fail "metrics-server"
h status alert-provider-crds -n krateo-system >/dev/null 2>&1 || h install alert-provider-crds oci://ghcr.io/krateo-platformops/charts/alert-provider-crds \
  --version $ALERT_CRDS_VERSION -n krateo-system --create-namespace >/dev/null
k get crd alerts.observability.krateo.io >/dev/null 2>&1 && pass "alert-provider CRDs $ALERT_CRDS_VERSION (Alert)" || fail "alert-provider CRDs"
declare -A VC=([alice]=alice [tenant-bob]=bobvc)
declare -A TENANT=([alice]=alice [tenant-bob]=bob)
for ns in alice tenant-bob; do
  k create ns "$ns" --dry-run=client -o yaml | k apply -f - >/dev/null
  k label ns "$ns" krateo.io/tenant=true "krateo.io/tenant-user=${TENANT[$ns]}" --overwrite >/dev/null
  h status "${VC[$ns]}" -n "$ns" >/dev/null 2>&1 || h install "${VC[$ns]}" vcluster --repo https://charts.loft.sh --version $VCLUSTER_VERSION -n "$ns" --wait --timeout 10m >/dev/null
done
for ns in alice tenant-bob; do
  for _ in $(seq 1 60); do k -n "$ns" get secret "vc-${VC[$ns]}" >/dev/null 2>&1 && break; sleep 5; done
  k -n "$ns" get secret "vc-${VC[$ns]}" >/dev/null 2>&1 && pass "vcluster ${VC[$ns]} up in $ns" || fail "vcluster ${VC[$ns]} in $ns"
done

# childjob <host ns> <name> <shell script run with `kc` = kubectl on the child>: a Job in the host
# namespace using the vcluster kubeconfig in-cluster. Prints the Job's log.
childjob() {
  local ns=$1 name=$2 script=$3 vc=${VC[$1]}
  k -n "$ns" delete job "$name" --ignore-not-found --wait=true >/dev/null
  cat <<EOF | k apply -f - >/dev/null
apiVersion: batch/v1
kind: Job
metadata: {name: $name, namespace: $ns}
spec:
  backoffLimit: 6
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: run
          image: docker.io/alpine/k8s:1.37.4@sha256:cab28545efcaa712d0493994d01040683f625ee4db65aa43c37d8e666a65a887
          command: [sh, -c]
          args:
            - |
              kc() { kubectl --server=https://$vc.$ns.svc:443 --tls-server-name=$vc.$ns --certificate-authority=/kc/certificate-authority --client-certificate=/kc/client-certificate --client-key=/kc/client-key "\$@"; }
              $script
          volumeMounts: [{name: kc, mountPath: /kc, readOnly: true}, {name: seed, mountPath: /seed, readOnly: true}]
      volumes:
        - {name: kc, secret: {secretName: vc-$vc}}
        - {name: seed, secret: {secretName: child-seed, optional: true}}
EOF
  k -n "$ns" wait --for=condition=complete "job/$name" --timeout=300s >/dev/null || return 1
  k -n "$ns" logs "job/$name"
}

step "2. seed each child: openrc (admin), fake OpenStack, a nova-compute pod"
ALICE_DATA='{"projects":[{"id":"a-admin","name":"admin"},{"id":"a-web","name":"web","tags":["env:prod"],"instances":2,"cores":4,"ram":8192,"gb":40,"fips":1},{"id":"a-bob","name":"bob","instances":1,"cores":1,"ram":1024,"gb":5}],"vcpus":32,"memory_mb":131072,"pools_gb":[500]}'
# bob's OpenStack reports NO compute at all, while his compute pod below burns CPU and memory.
BOB_DATA='{"projects":[{"id":"b-admin","name":"admin"},{"id":"b-app","name":"app","tags":["env:dev"],"instances":0,"cores":0,"ram":0,"gb":60,"fips":2}],"vcpus":16,"memory_mb":65536,"pools_gb":[200,100]}'
declare -A DATA=([alice]="$ALICE_DATA" [tenant-bob]="$BOB_DATA")
IDLE='[sh, -c, "sleep 1000000"]'
BUSY='[sh, -c, "while :; do :; done"]'
declare -A COMPUTE=([alice]="$IDLE" [tenant-bob]="$BUSY")
declare -A MEMHOLD=([alice]="0" [tenant-bob]="700")
seed() {
  local ns=$1 pw
  pw=$(head -c 18 /dev/urandom | base64 | tr -dc 'A-Za-z0-9') # throwaway fixture admin password, never on disk
  {
    k create ns openstack --dry-run=client -o yaml
    echo ---
    k -n openstack create secret generic keystone-keystone-admin --dry-run=client -o yaml \
      --from-literal=OS_AUTH_URL=http://keystone-api.openstack.svc.cluster.local:5000/keystone/v3 \
      --from-literal=OS_USERNAME=admin --from-literal="OS_PASSWORD=$pw" --from-literal=OS_PROJECT_NAME=admin \
      --from-literal=OS_USER_DOMAIN_NAME=default --from-literal=OS_PROJECT_DOMAIN_NAME=default --from-literal=OS_REGION_NAME=RegionOne
    echo ---
    cat <<EOF
apiVersion: apps/v1
kind: Deployment
metadata: {name: fake-openstack, namespace: openstack}
spec:
  selector: {matchLabels: {app: fake-openstack}}
  template:
    metadata: {labels: {app: fake-openstack}}
    spec:
      containers:
        - name: api
          image: gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
          command: [/opt/cmpuc/fake-openstack]
          envFrom: [{secretRef: {name: keystone-keystone-admin}}]
          env:
            - {name: FAKE_NAMESPACE, value: openstack}
            - {name: FAKE_DATA, value: '${DATA[$ns]}'}
          volumeMounts: [{name: bin, mountPath: /opt/cmpuc, readOnly: true}]
          readinessProbe: {tcpSocket: {port: 8080}}
      volumes: [{name: bin, hostPath: {path: /opt/cmpuc, type: Directory}}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: nova-compute, namespace: openstack}
spec:
  selector: {matchLabels: {application: nova, component: compute}}
  template:
    metadata: {labels: {application: nova, component: compute}}
    spec:
      containers:
        - name: cpu
          image: busybox:1.38.0@sha256:850f8d5ddea5167d5818f023fbbf809d9dcffc9d3c844e597e26b27b401ab7d5
          command: ${COMPUTE[$ns]}
        - name: mem
          image: python:3.15.3-alpine3.25@sha256:13776e2caf0d34b5e76aedb7cec8682d4912b694e2cfda15ec7391124c1d211b
          command: [python3, -c, "import time; b = bytes(range(256)) * (${MEMHOLD[$ns]} * 4096); time.sleep(10**9)"]
EOF
    for s in keystone-api:5000 nova-api:8774 cinder-api:8776 neutron-server:9696 glance-api:9292 placement-api:8778; do
      echo ---
      printf 'apiVersion: v1\nkind: Service\nmetadata: {name: %s, namespace: openstack}\nspec:\n  selector: {app: fake-openstack}\n  ports: [{name: api, port: %s, targetPort: 8080}]\n' "${s%%:*}" "${s##*:}"
    done
  } | k -n "$ns" create secret generic child-seed --from-file=seed.yaml=/dev/stdin --dry-run=client -o yaml | k apply -f - >/dev/null
  childjob "$ns" child-seed 'kc apply -f /seed/seed.yaml && kc -n openstack rollout restart deploy/fake-openstack' >/dev/null \
    && pass "child ${VC[$ns]} seeded through its own API" || fail "seed $ns"
  k -n "$ns" delete secret child-seed >/dev/null
}
for ns in alice tenant-bob; do seed "$ns"; done
for ns in alice tenant-bob; do
  vc=${VC[$ns]}
  for _ in $(seq 1 60); do
    ready=$(k -n "$ns" get pods -l "vcluster.loft.sh/managed-by=$vc" -o json | jq '[.items[] | select(.metadata.name | test("^(fake-openstack|nova-compute)")) | select(any(.status.conditions[]?; .type=="Ready" and .status=="True")) | .metadata.name | split("-")[0]] | unique | length')
    [ "$ready" = 2 ] && k -n "$ns" get svc "keystone-api-x-openstack-x-$vc" >/dev/null 2>&1 && break
    sleep 5
  done
  lbl=$(k -n "$ns" get pods -l "vcluster.loft.sh/managed-by=$vc,application=nova,component=compute" -o name | head -1)
  [ -n "$lbl" ] && pass "$ns: fake OpenStack Ready; the compute pod is on the host with its child labels ($lbl)" || fail "$ns: child pods ($ready ready)"
done

step "3. ClickHouse 26.8 (+ the collector's own user) + showback $SHOWBACK_VERSION + a TEST price list"
# The collector's ClickHouse user, declared like the platform declares users (installer#603:
# extraUsersConfig, password_sha256_hex only, grants per table). The password lives in a shell
# variable and the Secret only; the ConfigMap holds its sha256 (a verifier, not a secret).
CHPW=$(head -c 18 /dev/urandom | base64 | tr -dc 'A-Za-z0-9')
CHHASH=$(printf %s "$CHPW" | shasum -a 256 | awk '{print $1}')
k -n krateo-system create secret generic clickhouse-usage-collector-credentials --from-literal=username=usage_collector \
  --from-literal="password=$CHPW" --dry-run=client -o yaml | k apply -f - >/dev/null
cat <<EOF | k apply -f - >/dev/null
apiVersion: v1
kind: ConfigMap
metadata: {name: clickhouse-users, namespace: krateo-system}
data:
  cmp-usage-collector.xml: |
    <clickhouse><users><usage_collector>
      <password_sha256_hex>$CHHASH</password_sha256_hex>
      <networks><ip>::/0</ip></networks>
      <profile>default</profile><quota>default</quota>
      <grants><query>GRANT INSERT, CREATE TABLE ON cmp.health_records</query></grants>
    </usage_collector></users></clickhouse>
EOF
cat <<'EOF' | k apply -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata: {name: clickhouse, namespace: krateo-system}
spec:
  selector: {matchLabels: {app: clickhouse}}
  template:
    metadata: {labels: {app: clickhouse}}
    spec:
      containers:
        - name: clickhouse
          image: clickhouse/clickhouse-server:26.11.25.11-alpine@sha256:a0e767d4da1247655e5a57ff43aa0b98744e5b71ee1d42847bd4984943458f81
          env: [{name: CLICKHOUSE_SKIP_USER_SETUP, value: "1"}]
          ports: [{containerPort: 9000}, {containerPort: 8123}]
          volumeMounts: [{name: users, mountPath: /etc/clickhouse-server/users.d/cmp-usage-collector.xml, subPath: cmp-usage-collector.xml}]
      volumes: [{name: users, configMap: {name: clickhouse-users}}]
---
apiVersion: v1
kind: Service
metadata: {name: clickhouse, namespace: krateo-system}
spec:
  selector: {app: clickhouse}
  ports: [{name: native, port: 9000}, {name: http, port: 8123}]
EOF
k -n krateo-system rollout status deploy/clickhouse --timeout=600s >/dev/null
for _ in $(seq 1 60); do CH 'SELECT 1' >/dev/null 2>&1 && break; sleep 2; done
CH 'SELECT 1' >/dev/null 2>&1 && pass "ClickHouse up ($(CH 'SELECT version()'))" || fail "ClickHouse"
# The platform (krateo-observability) creates the contract database with the principal, so the
# collector never needs CREATE DATABASE. Mirror it here.
CH 'CREATE DATABASE IF NOT EXISTS cmp' && pass "database cmp created as the platform would" || fail "CREATE DATABASE cmp"
h status showback -n krateo-system >/dev/null 2>&1 || h install showback oci://ghcr.io/krateo-platformops/charts/showback --version $SHOWBACK_VERSION -n krateo-system \
  --set clickhouse.address=clickhouse.krateo-system.svc:9000 --wait --timeout 10m >/dev/null
k -n krateo-system rollout status deploy/showback --timeout=300s >/dev/null && pass "showback $SHOWBACK_VERSION up" || fail "showback"
curlpod() {
  k -n krateo-system delete pod "$1" --ignore-not-found >/dev/null
  k -n krateo-system run "$1" --restart=Never --image=curlimages/curl:8.24.0@sha256:7e4453d5b75226300a567e6b7b865d8c0da503d1550bbf5cd57849d69c8d9d4c --command -- sh -c "$2" >/dev/null
  k -n krateo-system wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$1" --timeout=120s >/dev/null
  k -n krateo-system logs "$1"
  k -n krateo-system delete pod "$1" --ignore-not-found >/dev/null
}
PRICES=$(python3 -I -c '
import json
m={"instances.count":"count","vcpu.used":"cores","ram.used":"MiB","storage.used":"GiB","floating_ips.count":"count",
   "vcpu.capacity":"cores","ram.capacity":"MiB","storage.capacity":"GiB"}
print(json.dumps([{"priceListId":"TEST-kind","blueprint":"openstack","metric":k,"unit":u+"-window",
  "unitPrice":0.0 if k.endswith(".capacity") else 1.0,"currency":"EUR","validFrom":"2026-01-01T00:00:00Z"} for k,u in m.items()]))')
out=$(curlpod pl "curl -s -XPOST http://showback.krateo-system.svc:8080/v1/pricelists -d '$PRICES'")
echo "$out" | grep -q '"upserted":8' && pass "price list loaded (TEST prices)" || fail "price list: $out"

step "4. the collector, from its chart (interval $INTERVAL, kind-sized integrity thresholds)"
rm -rf "$WORK/chart" && cp -r "$ROOT/helm/cmp-usage-collector" "$WORK/chart"
sed -i.bak 's/CHART_VERSION/0.0.0-kind/g' "$WORK/chart/Chart.yaml" "$WORK/chart/values.yaml" && rm -f "$WORK/chart/"*.bak
h upgrade --install cmp-usage-collector "$WORK/chart" -n krateo-system \
  --set showback.url=http://showback.krateo-system.svc:8080 --set collection.interval="$INTERVAL" --set collection.tick=10s \
  --set reader.rotationPeriod=0s --set-json integrity.busyCores=0.5 --set-json integrity.cpuSlackCores=0.3 --set-json integrity.memSlackMiB=256 \
  --set integrity.consecutiveWindows=2 --set alert.interval=15m --set alert.threshold=3 \
  --set health.clickhouse.existingSecret=clickhouse-usage-collector-credentials --set health.clickhouse.url=http://clickhouse.krateo-system.svc:8123 \
  --set health.tick=10s --set rbac.secretAccess=none \
  --set image.tag=kind-proof >/dev/null && pass "chart installed (Alert included)" || fail "chart install"
# No Kyverno on kind: grant each child's kubeconfig exactly as the chart's Kyverno policy would
# (templates/kyverno-kubeconfig-grant.yaml): a Role with `get` on vc-<vcluster> by name, bound to
# the collector's ServiceAccount, in the child's host namespace. Nothing cluster-wide.
for ns in alice tenant-bob; do
  vc=${VC[$ns]}
  printf 'apiVersion: rbac.authorization.k8s.io/v1\nkind: Role\nmetadata: {name: cmp-usage-collector-kubeconfig-%s, namespace: %s}\nrules: [{apiGroups: [""], resources: [secrets], resourceNames: ["vc-%s"], verbs: [get]}]\n---\napiVersion: rbac.authorization.k8s.io/v1\nkind: RoleBinding\nmetadata: {name: cmp-usage-collector-kubeconfig-%s, namespace: %s}\nroleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: cmp-usage-collector-kubeconfig-%s}\nsubjects: [{kind: ServiceAccount, name: cmp-usage-collector, namespace: krateo-system}]\n' \
    "$vc" "$ns" "$vc" "$vc" "$ns" "$vc" | k apply -f - >/dev/null && pass "$ns: per-child kubeconfig grant (get vc-$vc only)" || fail "$ns kubeconfig grant"
done
k auth can-i get secret/vc-alice -n alice --as=system:serviceaccount:krateo-system:cmp-usage-collector | grep -qx yes \
  && ! k auth can-i get secret/other -n alice --as=system:serviceaccount:krateo-system:cmp-usage-collector >/dev/null 2>&1 \
  && ! k auth can-i get secrets -n krateo-system --as=system:serviceaccount:krateo-system:cmp-usage-collector >/dev/null 2>&1 \
  && pass "the collector can get vc-alice, and no other Secret in alice or krateo-system" || fail "kubeconfig grant scope"
k -n krateo-system patch deploy cmp-usage-collector --type=json -p='[
 {"op":"replace","path":"/spec/template/spec/containers/0/image","value":"gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5"},
 {"op":"add","path":"/spec/template/spec/containers/0/command","value":["/opt/cmpuc/manager"]},
 {"op":"add","path":"/spec/template/spec/volumes","value":[{"name":"bin","hostPath":{"path":"/opt/cmpuc","type":"Directory"}}]},
 {"op":"add","path":"/spec/template/spec/containers/0/volumeMounts","value":[{"name":"bin","mountPath":"/opt/cmpuc","readOnly":true}]}]' >/dev/null
k -n krateo-system rollout status deploy/cmp-usage-collector --timeout=180s >/dev/null && pass "collector running" || fail "collector rollout"
al=$(k -n krateo-system get alert cmp-usage-collector-integrity -o jsonpath='{.spec.thresholdType} {.spec.threshold} {.spec.interval}' 2>&1)
[ "$al" = "above 3 15m" ] && pass "platform Alert admitted by the alert-provider CRD (CEL rules): thresholdType above, threshold 3 per 15m" || fail "Alert: $al"
ha=$(k -n krateo-system get alert cmp-usage-collector-health-writes -o jsonpath='{.spec.thresholdType} {.spec.threshold} {.spec.interval}' 2>&1)
[ "$ha" = "above 5 15m" ] && pass "health-write Alert admitted by the alert-provider CRD: thresholdType above, threshold 5 per 15m" || fail "health Alert: $ha"
status() { k get --raw "/api/v1/namespaces/krateo-system/services/cmp-usage-collector:8080/proxy/status"; }
metrics() { k get --raw "/api/v1/namespaces/krateo-system/services/cmp-usage-collector:8080/proxy/metrics" | grep '^cmp_usage_collector'; }
fakelog() { k -n "$1" logs "$(k -n "$1" get pods -l "vcluster.loft.sh/managed-by=${VC[$1]}" -o name | grep fake-openstack | head -1)"; }
for _ in $(seq 1 36); do
  [ "$(status 2>/dev/null | jq '[.installs[] | select(.lastResult=="success")] | length')" = 2 ] && break; sleep 5
done

step "5. (1) the reader credential"
status | jq -c '.installs[] | {tenant, credential, bootstrapCause, lastResult, forbidden, projects}'
for t in alice bob; do
  c=$(status | jq -r ".installs[] | select(.tenant==\"$t\") | \"\(.credential) \(.bootstrapCause)\"")
  [ "$c" = "admin-bootstrap missing" ] && pass "$t: first contact bootstrapped the reader with the admin openrc (cause missing)" || fail "$t first contact: $c"
done
echo "-- reader call matrix (alice), probed by the collector right after the bootstrap:"
status | jq -r '.installs[] | select(.tenant=="alice") | .readerCalls[] | "   \(.name)\tHTTP \(.status)\tallowed=\(.allowed)\texpected=\(.expectedAllowed)\tneeded=\(.needed)"' | column -t
bad=$(status | jq '[.installs[].readerCalls[] | select(.allowed != .expectedAllowed)] | length')
[ "$bad" = 0 ] && pass "every call of the matrix answered as the default policies say (needed ones allowed, admin-only ones 403)" || fail "$bad matrix mismatches"
# Metadata only: the stored credentials are never printed.
sec=$(k -n cmp-usage-readers get secrets -l app.kubernetes.io/component=reader-credential \
  -o jsonpath='{range .items[*]}{.metadata.annotations.cmp\.krateo\.io/host-namespace}/{.metadata.annotations.cmp\.krateo\.io/vcluster}/{.metadata.annotations.cmp\.krateo\.io/install-namespace} {end}')
[ "$sec" = "alice/alice/openstack tenant-bob/bobvc/openstack " ] || [ "$sec" = "tenant-bob/bobvc/openstack alice/alice/openstack " ] \
  && pass "reader credentials are in the parent (cmp-usage-readers: $sec)" || fail "reader credentials in the parent: $sec"
childjob alice reader-not-in-child 'kc -n openstack get secret krateo-usage-reader >/dev/null 2>&1 && echo present || echo absent' | grep -qx absent \
  && pass "no reader Secret in the child" || fail "a reader Secret is in the child"
echo "waiting three more windows..."
sleep 190
for t in alice bob; do
  c=$(status | jq -r ".installs[] | select(.tenant==\"$t\") | .credential")
  [ "$c" = reader ] && pass "$t: steady state collects with the reader" || fail "$t credential: $c"
done
for ns in alice tenant-bob; do
  adm=$(fakelog "$ns" | grep -c 'AUDIT admin POST /keystone/v3/auth/tokens')
  usage_by_admin=$(fakelog "$ns" | grep -E 'AUDIT admin GET /(nova|cinder|neutron)' | wc -l | tr -d ' ')
  usage_by_reader=$(fakelog "$ns" | grep -cE 'AUDIT krateo-usage-reader GET /(nova|cinder|neutron)')
  [ "$adm" = 1 ] && [ "$usage_by_admin" = 0 ] && [ "$usage_by_reader" -gt 0 ] \
    && pass "$ns: Keystone saw ONE admin authentication (the bootstrap) and $usage_by_reader usage reads, all by krateo-usage-reader" \
    || fail "$ns: admin auths $adm, admin usage reads $usage_by_admin, reader usage reads $usage_by_reader"
done
kcr=$(metrics | grep 'kubeconfig_reads_total' | grep 'tenant="alice"' | awk '{s+=$2} END {print s+0}')
[ "$kcr" = 1 ] && pass "alice's kubeconfig was read once (the bootstrap) across four windows" || fail "kubeconfig reads for alice: $kcr"
caps=$(CH "SELECT count() FROM showback.usage_records FINAL WHERE source='cmp-usage-collector' AND metric LIKE '%.capacity'")
forb=$(status | jq -r '.installs[] | select(.tenant=="alice") | .forbidden | join(",")')
[ "$caps" = 0 ] && [ "$forb" = "nova.hypervisor_statistics,cinder.pools" ] && pass "capacity is admin-only: reported forbidden ($forb), not written, never escalated" || fail "capacity: $caps rows, forbidden=$forb"
echo "-- the stored reader is refused (its password no longer matches Keystone's):"
an=$(k -n cmp-usage-readers get secrets -l app.kubernetes.io/component=reader-credential -o json | jq -r '.items[] | select(.metadata.annotations["cmp.krateo.io/host-namespace"]=="alice") | .metadata.name')
k -n cmp-usage-readers patch secret "$an" --type=merge -p '{"stringData":{"OS_PASSWORD":"not-the-password"}}' >/dev/null
for _ in $(seq 1 30); do
  [ "$(status | jq -r '.installs[] | select(.tenant=="alice") | .bootstrapCause')" = invalid ] && break; sleep 5
done
inv=$(metrics | grep 'admin_credential_reads_total' | grep 'tenant="alice"' | grep 'cause="invalid"' | awk '{print $2}')
[ "$(status | jq -r '.installs[] | select(.tenant=="alice") | .bootstrapCause')" = invalid ] && [ "${inv:-0}" = 1 ] \
  && pass "refused reader (401) re-bootstrapped: admin_credential_reads_total{cause=invalid}=1" || fail "invalid reader: reads=$inv"
metrics | grep -E 'credential_mode|admin_credential_reads|reader_bootstraps' | grep -v ' 0$'

step "6. (2) rows land with the parent's tenant; re-collecting does not double"
wrong=$(CH "SELECT count() FROM showback.usage_records FINAL WHERE source='cmp-usage-collector' AND NOT ((tags['cmp.krateo.io/child']='alice' AND tenant='alice') OR (tags['cmp.krateo.io/child']='bobvc' AND tenant='bob'))")
[ "$wrong" = 0 ] && pass "every record carries its child's host-namespace tenant" || fail "$wrong records with a wrong tenant"
[ "$(CH "SELECT tenant FROM showback.usage_records FINAL WHERE resource_id='a-bob' LIMIT 1")" = alice ] && pass "alice's project named 'bob' is billed to alice" || fail "project named bob"
for _ in $(seq 1 30); do s=$(date -u +%S); [ "$s" -lt 15 ] && break; sleep 2; done
W=$(CH "SELECT toString(toStartOfInterval(now64(3,'UTC'), INTERVAL 1 MINUTE))")
for _ in $(seq 1 15); do [ "$(CH "SELECT count() FROM showback.usage_records FINAL WHERE tenant='alice' AND window_start=toDateTime64('$W',3,'UTC')")" -gt 0 ] && break; sleep 2; done
raw1=$(CH "SELECT count() FROM showback.usage_records WHERE tenant='alice' AND window_start=toDateTime64('$W',3,'UTC')")
k -n krateo-system delete pod -l app.kubernetes.io/name=cmp-usage-collector --wait=true >/dev/null
k -n krateo-system rollout status deploy/cmp-usage-collector --timeout=120s >/dev/null
for _ in $(seq 1 20); do
  raw2=$(CH "SELECT count() FROM showback.usage_records WHERE tenant='alice' AND window_start=toDateTime64('$W',3,'UTC')")
  [ "$raw2" -gt "$raw1" ] && break; sleep 2
done
fin=$(CH "SELECT count() FROM showback.usage_records FINAL WHERE tenant='alice' AND window_start=toDateTime64('$W',3,'UTC')")
[ "$raw2" -gt "$raw1" ] && [ "$fin" = "$raw1" ] && pass "restart re-sent window $W ($raw1 -> $raw2 raw rows), counted once ($fin)" || fail "re-collection: raw $raw1->$raw2, FINAL $fin"
c=$(status | jq -r '.installs[] | select(.tenant=="alice") | .credential')
[ "$c" = reader ] && pass "the restarted collector used the stored reader, no admin read" || fail "after restart: $c"
day=$(date -u +%Y-%m-%d); tomorrow=$(date -u -v+1d +%Y-%m-%d 2>/dev/null || date -u -d tomorrow +%Y-%m-%d)
curlpod rr "curl -s -XPOST 'http://showback.krateo-system.svc:8080/v1/admin/rerate?from=$day&to=$tomorrow'" >/dev/null
nwin=$(CH "SELECT count(DISTINCT window_start) FROM showback.usage_records FINAL WHERE tenant='alice' AND metric='vcpu.used'")
q=$(curlpod q1 "curl -s 'http://showback.krateo-system.svc:8080/v1/showback?tenant=alice&metric=vcpu.used&granularity=daily'" | jq '[.items[].quantity] | add')
[ "$q" = "$((5 * nwin))" ] && pass "showback daily vcpu.used for alice = $q = 5 x $nwin windows" || fail "alice vcpu.used = $q, want $((5 * nwin))"
nb=$(CH "SELECT count(DISTINCT window_start) FROM showback.usage_records FINAL WHERE tenant='bob' AND metric='storage.used'")
qb=$(curlpod q2 "curl -s 'http://showback.krateo-system.svc:8080/v1/showback?tenant=bob&metric=storage.used&granularity=daily'" | jq '[.items[].quantity] | add')
[ "$qb" = "$((60 * nb))" ] && pass "showback daily storage.used for bob = $qb = 60 x $nb windows" || fail "bob storage.used = $qb, want $((60 * nb))"

step "7. (3) host-side integrity cross-check"
k top pods -n tenant-bob 2>/dev/null | grep -E 'NAME|nova-compute' || echo "(k top: no data yet)"
for _ in $(seq 1 40); do
  n=$(metrics | grep 'integrity_flagged' | grep 'tenant="bob"' | grep -c ' 1$')
  [ "$n" -ge 3 ] && break; sleep 10
done
status | jq -c '.installs[] | {tenant, host: .hostSignals, checks: [.integrity[] | {name, state, host, reported, limit, consecutive, flagged}]}'
for ck in instances_zero_compute_busy vcpu_underreported ram_underreported; do
  v=$(metrics | grep 'integrity_flagged' | grep 'tenant="bob"' | grep "check=\"$ck\"" | awk '{print $2}')
  [ "$v" = 1 ] && pass "bob flagged: $ck" || fail "bob $ck flagged=$v"
done
src=$(status | jq -r '.installs[] | select(.tenant=="bob") | .hostSignals.source')
[ "$src" = usage ] && pass "bob's host signal is MEASURED usage (metrics-server), not tenant-written requests" || fail "bob signal source: $src"
af=$(metrics | grep 'integrity_flagged' | grep 'tenant="alice"' | grep -c ' 1$')
[ "$af" = 0 ] && pass "alice (honest, idle compute pod) not flagged" || fail "alice flagged on $af checks"
st=$(status | jq -r '.installs[] | select(.tenant=="bob") | .integrity[] | select(.name=="storage_exceeds_backing") | .state')
[ "$st" = no_signal ] && pass "storage check: no_signal (no storage selector configured), as documented" || fail "storage check: $st"
lines=$(k -n krateo-system logs deploy/cmp-usage-collector | grep -c 'cmp.integrity.flagged check=')
[ "$lines" -ge 1 ] && pass "$lines flag log lines with the marker the Alert matches" || fail "no flag log line"
k -n krateo-system logs deploy/cmp-usage-collector | grep 'cmp.integrity.flagged check=' | head -3 | jq -r .msg 2>/dev/null
bobv=$(CH "SELECT sum(quantity) FROM showback.usage_records FINAL WHERE tenant='bob' AND metric='vcpu.used'")
[ "$bobv" = 0 ] && pass "a flag is not a billing change: bob's records stay what his OpenStack reported (vcpu.used 0)" || fail "bob vcpu.used=$bobv"

step "8. (4) an unreachable child is reported, not zero-filled"
k -n tenant-bob scale statefulset bobvc --replicas=0 >/dev/null
k -n tenant-bob wait --for=delete pod/bobvc-0 --timeout=120s >/dev/null 2>&1
DOWN=$(CH "SELECT toString(now64(3,'UTC'))")
sleep 150
st=$(status | jq -r '.installs[] | select(.tenant=="bob") | "\(.lastResult) \(.lastReason) \(.gaps) \(.credential)"')
set -- $st
[ "${1:-}" = failed ] && [ "${2:-}" = child_unreachable ] && [ "${3:-0}" -ge 1 ] && [ "${4:-}" = failed ] \
  && pass "/status reports bob: failed, child_unreachable, $3 missed window(s), credential failed" || fail "/status for bob: $st"
hl=$(CH "SELECT component, status, reason FROM cmp.health_records WHERE tenant='bob' AND checked_at = (SELECT max(checked_at) FROM cmp.health_records WHERE tenant='bob') ORDER BY component FORMAT TSV")
echo "$hl" | sed 's/^/   bob health: /'
echo "$hl" | grep -q "^_service${T}Unknown${T}" && echo "$hl" | grep -q "^identity${T}Unknown${T}catalog unavailable: child API" \
  && pass "bob's child down: health rows are Unknown (catalog unavailable), not missing" || fail "bob health during the outage"
after=$(CH "SELECT count() FROM showback.usage_records FINAL WHERE tenant='bob' AND window_start > toDateTime64('$DOWN',3,'UTC')")
[ "$after" = 0 ] && pass "no bob record after the outage began" || fail "$after bob records after the outage"
k -n tenant-bob scale statefulset bobvc --replicas=1 >/dev/null
for _ in $(seq 1 40); do [ "$(status | jq -r '.installs[] | select(.tenant=="bob") | .lastResult')" = success ] && break; sleep 5; done
c=$(status | jq -r '.installs[] | select(.tenant=="bob") | .credential')
[ "$c" = reader ] && pass "bob back, collected with the stored reader (no admin read)" || fail "bob after recovery: $c"

step "9. what the collector may do"
sa=system:serviceaccount:krateo-system:cmp-usage-collector
k auth can-i get secrets -n alice --as=$sa >/dev/null && ! k auth can-i list secrets -n alice --as=$sa >/dev/null && ! k auth can-i watch secrets -A --as=$sa >/dev/null \
  && pass "parent Secrets: get only (the vcluster kubeconfig)" || fail "secret verbs"
k auth can-i list pods -n alice --as=$sa >/dev/null && k auth can-i list pods.metrics.k8s.io -n alice --as=$sa >/dev/null && ! k auth can-i create pods -n alice --as=$sa >/dev/null \
  && ! k auth can-i update services -n alice --as=$sa >/dev/null && ! k auth can-i create secrets -n alice --as=$sa >/dev/null \
  && pass "integrity reads (pods, pod metrics) and no write anywhere in tenant namespaces" || fail "verbs"
leak=$(k -n krateo-system logs deploy/cmp-usage-collector | grep -c -E "OS_PASSWORD|BEGIN (RSA |EC )?PRIVATE|client-key-data|$CHPW" || true)
[ "$leak" = 0 ] && pass "no credential material in the collector's logs" || fail "credential material in logs ($leak lines)"

step "10. (5) health rows: per component, CMP tenant, the collector's own ClickHouse user"
# latest <tenant>: the tenant's rows of its latest write (component, status, reason), tab-separated.
latest() { CH "SELECT component, status, reason FROM cmp.health_records FINAL WHERE tenant='$1' AND checked_at = (SELECT max(checked_at) FROM cmp.health_records WHERE tenant='$1') ORDER BY component FORMAT TSV"; }
for _ in $(seq 1 30); do [ "$(latest bob | grep -c .)" -ge 7 ] && [ "$(latest alice | grep -c .)" -ge 7 ] && break; sleep 5; done
want=$(printf 'compute\tOK\thttp 401\nidentity\tOK\thttp 200\nimage\tOK\thttp 300\nnetwork\tOK\thttp 200\nplacement\tOK\thttp 200\nvolumev3\tOK\thttp 401\n_service\tOK\tworst of components' | sort)
for t in alice bob; do
  out=$(latest "$t"); echo "$out" | sed "s/^/   $t: /"
  [ "$(echo "$out" | sort)" = "$want" ] && pass "$t: one row per catalog component + _service, all OK (Glance's 300 is OK)" || fail "$t health rows"
done
n=$(CH "SELECT count() FROM cmp.health_records WHERE tenant NOT IN ('alice','bob')")
[ "$n" = 0 ] && pass "every health row carries a CMP tenant (no tenant '' row)" || fail "$n health rows without a CMP tenant"
CH "SHOW CREATE TABLE cmp.health_records" | grep -q "ReplacingMergeTree(checked_at)" && pass "table bootstrapped by the collector with the emitter's DDL (ReplacingMergeTree(checked_at))" || fail "health table DDL"
CH "SYSTEM FLUSH LOGS" >/dev/null 2>&1
byme=$(CH "SELECT count() FROM system.query_log WHERE type='QueryFinish' AND user='cmp_usage_collector' AND query LIKE 'INSERT INTO cmp.health_records%'")
bydef=$(CH "SELECT count() FROM system.query_log WHERE type='QueryFinish' AND user='default' AND query LIKE 'INSERT INTO cmp.health_records%'")
[ "$byme" -gt 0 ] && [ "$bydef" = 0 ] && pass "health inserts ran as cmp_usage_collector ($byme), none as default" || fail "inserts: own user $byme, default $bydef"
CH "SHOW GRANTS FOR cmp_usage_collector" | sed 's/^/   /'
raw=$(CH "SELECT count() FROM cmp.health_records WHERE tenant='alice' AND component='_service'")
ids=$(CH "SELECT count() FROM cmp.health_records FINAL WHERE tenant='alice' AND component='_service'")
echo "   alice _service: $raw raw rows, $ids after FINAL (one per window: retries replace)"

echo "-- alice breaks Neutron (503) and deploys Heat without registering it in the catalog:"
childjob alice break-health 'kc -n openstack set env deploy/fake-openstack FAKE_FAIL=/neutron=503 >/dev/null && kc -n openstack create service clusterip heat-api --tcp=8004:8080 --dry-run=client -o yaml | kc apply -f - >/dev/null && kc -n openstack patch svc heat-api -p "{\"spec\":{\"selector\":{\"app\":\"fake-openstack\"}}}" >/dev/null && echo ok' >/dev/null \
  && pass "alice's child changed through its own API" || fail "break-health"
for _ in $(seq 1 48); do out=$(latest alice); echo "$out" | grep -q "^network${T}Critical" && echo "$out" | grep -q "^orchestration${T}Critical" && break; sleep 5; done
out=$(latest alice); echo "$out" | sed 's/^/   alice: /'
echo "$out" | grep -qx "network${T}Critical${T}http 503" && pass "broken component: network Critical (http 503)" || fail "network row"
echo "$out" | grep -q "^orchestration${T}Critical${T}expected (child Service heat-api exists) but absent from the catalog" && pass "expected-but-absent component: orchestration Critical" || fail "orchestration row"
echo "$out" | grep -qx "_service${T}Critical${T}worst of components" && pass "alice _service = Critical (worst of components)" || fail "alice _service"
latest bob | grep -q "^_service${T}OK${T}" && pass "bob unaffected: _service OK" || fail "bob _service"
k -n krateo-system exec deploy/clickhouse -- clickhouse-client -q "SELECT tenant, component, status, reason, checked_at FROM cmp.health_records FINAL WHERE checked_at = (SELECT max(checked_at) FROM cmp.health_records) ORDER BY tenant, component FORMAT PrettyCompactMonoBlock"

echo "-- ClickHouse absent:"
k -n krateo-system scale deploy/clickhouse --replicas=0 >/dev/null
k -n krateo-system wait --for=delete pod -l app=clickhouse --timeout=120s >/dev/null 2>&1
for _ in $(seq 1 30); do [ "$(status | jq -r '.health.lastResult')" = failed ] && break; sleep 5; done
status | jq -c '.health | {window, written, attempts, lastResult, lastReason, lastError, gaps}'
hr=$(status | jq -r '.health | "\(.lastResult) \(.lastReason) \(.written)"')
[ "$hr" = "failed clickhouse_unreachable false" ] && pass "/status: health write failed, clickhouse_unreachable, window not written" || fail "/status health: $hr"
fw=$(metrics | grep 'health_writes_total{reason="clickhouse_unreachable",result="failed"}' | awk '{print $2}')
[ "${fw:-0}" -ge 1 ] 2>/dev/null && pass "metric cmp_usage_collector_health_writes_total{result=failed,reason=clickhouse_unreachable} = $fw" || fail "failed-write metric: $fw"
ml=$(k -n krateo-system logs deploy/cmp-usage-collector --since=3m | grep -c 'cmp.health.write_failed reason=clickhouse_unreachable')
[ "$ml" -ge 1 ] && pass "$ml error log lines with the marker the health Alert counts" || fail "no write_failed log line"
k -n krateo-system logs deploy/cmp-usage-collector --since=3m | grep 'cmp.health.write_failed' | tail -1 | cut -c1-400
sleep 70
g=$(status | jq -r '.health.gaps')
[ "${g:-0}" -ge 1 ] && pass "a window that ended unwritten is counted as a gap ($g)" || fail "health gaps: $g"
k -n krateo-system scale deploy/clickhouse --replicas=1 >/dev/null
k -n krateo-system rollout status deploy/clickhouse --timeout=300s >/dev/null
for _ in $(seq 1 60); do CH 'SELECT 1' >/dev/null 2>&1 && break; sleep 2; done
CH 'CREATE DATABASE IF NOT EXISTS cmp' >/dev/null
for _ in $(seq 1 40); do [ "$(status | jq -r '.health.lastResult')" = success ] && break; sleep 5; done
[ "$(status | jq -r '.health.lastResult')" = success ] && pass "ClickHouse back: health written again" || fail "after ClickHouse recovery: $(status | jq -c .health.lastResult)"

echo
echo "e2e-kind: $PASS passed, $FAIL failed"
[ "$FAIL" = 0 ]
