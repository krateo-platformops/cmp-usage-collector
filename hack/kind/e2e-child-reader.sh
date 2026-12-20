#!/usr/bin/env bash
# The kind proof of the child reader, on a disposable plain kind cluster (no vcluster, no showback,
# no ClickHouse): the cluster plays the parent AND the child, and a fake showback records what the
# reader posts, so the contract is proven end to end against a real kube-apiserver.
#
#   usage: ~/krateo/heavy.sh bash hack/kind/e2e-child-reader.sh        (KEEP=1 keeps the cluster)
#
# Parent side: a tenant namespace (krateo.io/tenant-user), a SelfserviceKrateo composition whose
# status.childAccess names a Secret that holds a kubeconfig of the read-only identity
# (ServiceAccount showback-reader, the ClusterRole of the contract), a blueprint record (Kind ->
# blueprint) and one MeterDefinition. The kubeconfig is assembled in memory and piped into the
# Secret: no credential is written to disk or printed.
#
# Proves: (1) compute rows per composition (composition-id label -> its blueprint, krateo-system
# and kyverno pods -> the child composition itself, the rest -> _unattributed), basis=requests (kind has no
# metrics-server); (2) the observed compute total equals the attributed rows of the same window;
# (3) ledger revisions from the composition CRs and the MeterDefinition, with class and the open
# rows read back from showback; (4) a deleted object ends its row (estimated); (5) heartbeats: ok
# after a complete snapshot, forbidden_kind with a missing grant, no_credential without the
# Secret, unauthorized with a deleted identity, never an ok in those spans; never_observed first.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-childreader-e2e}
WORK=${WORK:-$ROOT/hack/.work/child-reader}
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
"$WORK/fake-showback" -addr 127.0.0.1:18082 -log "$LOG" 2>"$WORK/fake-showback.err" &
PIDS+=($!)
pass "cluster and binaries up"

step "1. the parent: CRDs, tenant, blueprint record, MeterDefinition"
crd() { # crd GROUP KIND PLURAL SCOPE VERSION
  k apply -f - >/dev/null <<YAML
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: $3.$1}
spec:
  group: $1
  scope: $4
  names: {kind: $2, plural: $3, singular: $(echo "$2" | tr 'A-Z' 'a-z')}
  versions:
    - name: $5
      served: true
      storage: true
      subresources: {status: {}}
      schema:
        openAPIV3Schema:
          type: object
          x-kubernetes-preserve-unknown-fields: true
YAML
}
crd composition.krateo.io SelfserviceKrateo selfservicekrateoes Namespaced v0-2-1
crd composition.krateo.io WebApp webapps Namespaced v1-0-0
crd showback.krateo.io MeterDefinition meterdefinitions Cluster v1alpha1
k wait --for=condition=Established crd/selfservicekrateoes.composition.krateo.io crd/webapps.composition.krateo.io crd/meterdefinitions.showback.krateo.io --timeout=60s >/dev/null
k create ns tenant-alice >/dev/null && k label ns tenant-alice krateo.io/tenant-user=alice krateo.io/tenant=true >/dev/null
k create ns krateo-blueprint-records >/dev/null
k -n krateo-blueprint-records create configmap blueprint-record-web-app --from-literal=chart.url=oci://registry.example/charts/web-app --from-literal=approved.digest="sha256:$(printf 'a%.0s' $(seq 64))" >/dev/null
k apply -f - >/dev/null <<'YAML'
apiVersion: showback.krateo.io/v1alpha1
kind: MeterDefinition
metadata: {name: services}
spec:
  metric: net.service
  unit: service
  match:
    resource: {group: "", kind: Service}
  class:
    from:
      - path: spec.type
    default: other
  quantity: {value: 1}
YAML
k create ns krateo-system >/dev/null 2>&1; k create ns kyverno >/dev/null; k create ns apps >/dev/null
pass "parent seeded"

step "2. the child: workloads, and the read-only identity published through status.childAccess"
k apply -f - >/dev/null <<'YAML'
apiVersion: composition.krateo.io/v1-0-0
kind: WebApp
metadata: {name: shop, namespace: apps}
spec: {}
YAML
WEBUID=$(k -n apps get webapps.composition.krateo.io shop -o jsonpath='{.metadata.uid}')
pod() { # pod NS NAME COMPOSITION_LABEL CPU MEM
  local lbl=""; [ -n "$3" ] && lbl="krateo.io/composition-id: $3"
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $2, namespace: $1, labels: {app: $2, $lbl}}
spec:
  containers:
    - name: main
      image: registry.k8s.io/pause:3.10.2@sha256:f548e0e8e3dc1896ca956272154dde3314e8cc4fde0a57577ee9fa1c63f5baf4
      resources: {requests: {cpu: $4, memory: $5}}
YAML
}
pod apps web "$WEBUID" 200m 128Mi
pod apps loose "" 100m 64Mi
pod krateo-system portal "" 50m 32Mi
pod kyverno admission "" 50m 32Mi
k -n apps create service clusterip svc-a --tcp=80:80 >/dev/null
k -n apps label service svc-a "krateo.io/composition-id=$WEBUID" >/dev/null
k -n apps wait --for=condition=Ready pod/web pod/loose --timeout=120s >/dev/null && k -n krateo-system wait --for=condition=Ready pod/portal --timeout=120s >/dev/null && k -n kyverno wait --for=condition=Ready pod/admission --timeout=120s >/dev/null && pass "workloads running" || fail "workloads not ready"

k apply -f - >/dev/null <<'YAML'
apiVersion: composition.krateo.io/v0-2-1
kind: SelfserviceKrateo
metadata: {name: alice, namespace: tenant-alice}
spec: {}
YAML
SKUID=$(k -n tenant-alice get selfservicekrateoes.composition.krateo.io alice -o jsonpath='{.metadata.uid}')
k -n krateo-system create serviceaccount showback-reader >/dev/null
k apply -f - >/dev/null <<'YAML'
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: showback-reader}
rules:
  - {apiGroups: [""], resources: [pods, persistentvolumeclaims, namespaces, services], verbs: [get, list, watch]}
  - {apiGroups: [composition.krateo.io], resources: ["*"], verbs: [get, list, watch]}
  - {apiGroups: [metrics.k8s.io], resources: [pods, nodes], verbs: [get, list]}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: showback-reader}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: showback-reader}
subjects: [{kind: ServiceAccount, name: showback-reader, namespace: krateo-system}]
YAML
make_secret() { # the kubeconfig never touches the disk: process substitution, piped to the Secret
  local server ca
  server=$(k config view --minify --raw -o jsonpath='{.clusters[0].cluster.server}')
  ca=$(k config view --minify --raw -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')
  k -n tenant-alice delete secret alice-reader --ignore-not-found >/dev/null
  k -n tenant-alice create secret generic alice-reader --from-file=kubeconfig=<(cat <<YAML
apiVersion: v1
kind: Config
clusters: [{name: child, cluster: {server: "$server", certificate-authority-data: "$ca"}}]
users: [{name: showback-reader, user: {token: "$(k -n krateo-system create token showback-reader --duration=2h)"}}]
contexts: [{name: child, context: {cluster: child, user: showback-reader}}]
current-context: child
YAML
) >/dev/null
}
make_secret
k -n tenant-alice patch selfservicekrateoes.composition.krateo.io alice --subresource=status --type=merge -p '{"status":{"childAccess":{"version":"v1","secretRef":{"name":"alice-reader","key":"kubeconfig"},"identity":"showback-reader","observedAt":"2026-12-14T09:00:00Z"}}}' >/dev/null && pass "status.childAccess published" || fail "status patch"

step "3. run the reader (poll 5 s, billing window 2 m, one-minute samples on)"
KUBECONFIG="$KCFG" "$WORK/host-meter" child-reader --showback-url http://127.0.0.1:18082 --showback-token-file "" --org e2e \
  --samples --poll 5s --jitter 1s --refresh 10s --interval 2m --grace 20s --child-timeout 10s --metrics-addr 127.0.0.1:18083 >"$WORK/reader.log" 2>&1 &
PIDS+=($!)

hb() { jq -c 'select(.endpoint=="heartbeat") | .heartbeat' "$LOG" 2>/dev/null; }
rows() { jq -c 'select(.post!=null) | .records[]' "$LOG" 2>/dev/null; }
wait_for() { # wait_for SECONDS DESCRIPTION CMD...
  local t=$1 d=$2; shift 2
  for _ in $(seq 1 "$t"); do if "$@" >/dev/null 2>&1; then pass "$d"; return 0; fi; sleep 1; done
  fail "$d (timed out after ${t}s)"; return 1
}
has_hb() { hb | jq -e --arg f "$1" --arg s "$2" 'select(.feed==$f and .status==$s)' >/dev/null; }

step "4. heartbeats, compute rows, observed totals"
wait_for 60 "never_observed, then ok, for compute" has_hb compute ok
has_hb compute never_observed && pass "never_observed was posted before the first snapshot" || fail "no never_observed heartbeat"
wait_for 60 "ok for external" has_hb external ok
# two closed windows: the first may be partial (the reader started inside it)
wait_for 420 "compute rows for two windows" bash -c "[ \$(jq -r 'select(.post!=null) | .records[].windowStart' '$LOG' | sort -u | wc -l) -ge 2 ]"
LAST=$(rows | jq -r '.windowStart' | sort -u | tail -1)
q() { rows | jq -c --arg w "$LAST" --arg m "$1" --arg c "$2" "select(.windowStart==\$w and .metric==\$m and (.composition_id // \"\")==\$c)"; }
near() { awk -v a="$1" -v b="$2" 'BEGIN{d=a-b; if (d<0) d=-d; exit !(d<0.011)}'; }
web=$(q compute.cpu "$WEBUID" | jq -r .quantity | head -1)
near "${web:-0}" 0.2 && pass "web composition: cpu $web (200m requested)" || fail "web composition cpu '${web:-none}', want 0.2"
q compute.cpu "$WEBUID" | jq -e '.blueprint=="web-app" and .blueprint_version=="v1-0-0" and .tags.basis=="requests" and .source=="host-meter" and .tenant=="alice"' >/dev/null && pass "blueprint, version, basis=requests, source, tenant" || fail "web row fields: $(q compute.cpu "$WEBUID")"
plat=$(q compute.cpu "$SKUID" | jq -r .quantity | head -1)
q compute.cpu "$SKUID" | jq -e '.blueprint=="selfservice-krateo"' >/dev/null && awk -v a="${plat:-0}" 'BEGIN{exit !(a>=0.0999)}' && pass "krateo-system, kyverno and kube-system pods are the child composition: cpu $plat (50m + 50m + the kind control plane in kube-system)" || fail "platform row '${plat:-none}'"
q compute.cpu "" | jq -e '.blueprint=="_unattributed" and .resourceId=="_unattributed"' >/dev/null && pass "unlabelled pods land in _unattributed" || fail "no _unattributed row"
unat=$(q compute.cpu "" | jq -r .quantity | head -1)
near "${unat:-0}" 0.1 && pass "the kyverno pod is attributed, not unattributed: _unattributed cpu $unat (only the 100m apps pod)" || fail "_unattributed cpu '${unat:-none}', want 0.1 (kyverno pod leaked?)"
attr=$(rows | jq -s --arg w "$LAST" '[.[]|select(.windowStart==$w and .metric=="compute.cpu")|.quantity]|add')
obs=$(jq -s --arg w "$LAST" '[.[]|select(.endpoint=="observed")|.rows[]|select(.feed=="compute" and .metric=="compute.cpu" and .window_start==$w)|.quantity]|last' "$LOG")
awk -v a="$attr" -v b="$obs" 'BEGIN{d=a-b; if (d<0) d=-d; exit !(b!="null" && d<0.001)}' && pass "observed compute total ($obs) equals the attributed rows ($attr)" || fail "observed $obs vs attributed $attr in window $LAST"

step "4b. one-minute samples: a separate series, the billing window untouched"
smp() { jq -c 'select(.endpoint=="samples") | .rows[]' "$LOG" 2>/dev/null; }
wait_for 120 "at least three distinct whole minutes of samples" bash -c "[ \$(jq -r 'select(.endpoint==\"samples\") | .rows[].minute' '$LOG' | sort -u | wc -l) -ge 3 ]"
SM=$(smp | jq -r '.minute' | sort -u | tail -2 | head -1)
sq() { smp | jq -c --arg m "$SM" --arg k "$1" --arg c "$2" 'select(.minute==$m and .metric==$k and (.composition_id // "")==$c)'; }
sweb=$(sq compute.cpu "$WEBUID" | jq -r .quantity | head -1)
near "${sweb:-0}" 0.2 && pass "sample of the web composition at $SM: cpu $sweb (200m requested)" || fail "web sample '${sweb:-none}' at $SM, want 0.2"
stot=$(sq compute.cpu "" | jq -r .quantity | head -1)
sumcomp=$(smp | jq -s --arg m "$SM" '[.[]|select(.minute==$m and .metric=="compute.cpu" and (.composition_id // "")!="")|.quantity]|add')
awk -v t="${stot:-0}" -v c="${sumcomp:-0}" 'BEGIN{exit !(t>0 && c<=t+0.001)}' && pass "the tenant total ($stot) holds every composition's sum ($sumcomp)" || fail "tenant total $stot vs compositions $sumcomp"
smp | jq -e 'select(.feed!="compute" or .tenant!="alice" or .source!="host-meter")' >/dev/null && fail "a sample with another feed, tenant or source" || pass "every sample is compute / alice / host-meter"
smp | jq -r '.minute' | awk 'BEGIN{bad=0} {if (substr($0,17,3)!=":00") bad++} END{exit bad}' && pass "every sample is aligned to a whole minute" || fail "an unaligned sample minute"
# the control: billing rows are still one per window of the billing length, never a minute
rows | jq -e 'select(((.windowEnd|fromdateiso8601)-(.windowStart|fromdateiso8601))!=120)' >/dev/null && fail "a billing row with a window other than the 2 m billing window" || pass "every billing row keeps the 2 m billing window (the samples did not shorten it)"
NB=$(rows | jq -s '[.[]|select(.metric=="compute.cpu")]|length'); NU=$(rows | jq -s '[.[]|select(.metric=="compute.cpu")|.recordId]|unique|length')
[ "$NB" -ge 1 ] && [ "$NB" -le "$((NU * 2))" ] && pass "billing cpu rows: $NB posts for $NU distinct records (re-sends only)" || fail "billing rows $NB posts, $NU distinct"

step "5. the resource ledger"
rev() { jq -c --arg r "$1" --arg m "$2" 'select(.endpoint=="resources") | .revisions[] | select(.resource_id==$r and .metric==$m)' "$LOG"; }
rev "$WEBUID" "" | jq -e '.type=="composition" and .blueprint=="web-app" and .blueprint_version=="v1-0-0" and .composition_id==.resource_id' >/dev/null && pass "composition revision from the composition CR" || fail "no composition revision for the WebApp"
rev "$SKUID" "" | jq -e '.type=="composition" and .blueprint=="selfservice-krateo"' >/dev/null && pass "the parent composition is recorded" || fail "no revision for the SelfserviceKrateo"
SVC=$(k -n apps get service svc-a -o jsonpath='{.metadata.uid}')
rev "$SVC" net.service | jq -e '.type=="managed-resource" and .composition_id=="'"$WEBUID"'" and .attributes.class=="ClusterIP" and .quantity==1 and .unit=="service" and .ended_at==null' >/dev/null && pass "MeterDefinition row: class from spec.type, owned by the composition" || fail "service revision: $(rev "$SVC" net.service)"
jq -e 'select(.endpoint=="observed") | .rows[] | select(.feed=="external" and .metric=="net.service" and .quantity>=2)' "$LOG" >/dev/null && pass "observed external counts ALL objects of the kind (kubernetes, kube-dns, svc-a)" || fail "observed external count"
wait_for 40 "MeterDefinition status carries the counts (1 child watching, all Services observed)" bash -c "kubectl --kubeconfig '$KCFG' get meterdefinition services -o json | jq -e '.status.childrenWatched==1 and .status.objectsObserved>=2'"
k -n apps delete service svc-a >/dev/null
wait_for 40 "a deleted object ends its row (estimated)" bash -c "jq -e 'select(.endpoint==\"resources\") | .revisions[] | select(.resource_id==\"$SVC\" and .ended_at!=null and .ended_estimated==true)' '$LOG'"

step "6. failure classes; no ok heartbeat inside a failure"
since() { hb | jq -c --arg f "$1" --arg s "$2" "select(.feed==\$f and .status==\$s)" | wc -l | tr -d ' '; }
oks() { since compute ok; }
# 6a. a missing grant: forbidden_kind
k patch clusterrole showback-reader --type=json -p '[{"op":"replace","path":"/rules/0/resources","value":["pods","persistentvolumeclaims","namespaces"]}]' >/dev/null
BASE=$(oks)
# the MeterDefinition kind (Service) is no longer readable
wait_for 40 "forbidden_kind without the grant" has_hb external forbidden_kind
sleep 12; [ "$(oks)" -le "$((BASE+1))" ] && pass "no ok heartbeat while a kind is forbidden" || fail "ok heartbeats kept coming while forbidden"
k patch clusterrole showback-reader --type=json -p '[{"op":"replace","path":"/rules/0/resources","value":["pods","persistentvolumeclaims","namespaces","services"]}]' >/dev/null
# 6b. no credential
k -n tenant-alice delete secret alice-reader >/dev/null
wait_for 40 "no_credential without the Secret" has_hb compute no_credential
# 6c. the identity is revoked
make_secret
wait_for 40 "ok again with a restored credential" bash -c "[ \$(jq -c 'select(.endpoint==\"heartbeat\") | .heartbeat | select(.feed==\"compute\" and .status==\"ok\")' '$LOG' | wc -l) -gt $((BASE+1)) ]"
k -n krateo-system delete serviceaccount showback-reader >/dev/null
wait_for 40 "unauthorized with a revoked identity" has_hb compute unauthorized

step "7. the log of the reader carries no credential"
if grep -Eq 'eyJ[A-Za-z0-9_-]{10,}|BEGIN (RSA|EC )?PRIVATE|certificate-authority-data' "$WORK/reader.log"; then fail "credential material in the reader log"; else pass "no token, key or CA in the reader log"; fi

echo; echo "passed $PASS, failed $FAIL"
if [ "$FAIL" -ne 0 ]; then echo "--- reader.log"; tail -n 40 "$WORK/reader.log" | cut -c1-300; echo "--- fake-showback"; tail -n 5 "$WORK/fake-showback.err"; fi
[ "$FAIL" -eq 0 ]
