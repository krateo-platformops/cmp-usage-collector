#!/usr/bin/env bash
# The upgrade path of the chart's Kyverno grants, on a disposable plain kind cluster with a real Kyverno:
# install an older chart whose grants are legacy kyverno.io/v1 ClusterPolicies, upgrade to a newer chart
# whose grants are policies.kyverno.io/v1 GeneratingPolicies, and watch the generated Roles and
# RoleBindings through the swap: does any of them disappear (a gap), and do their UIDs change?
#
#   usage: ~/krateo/heavy.sh bash hack/kind/e2e-upgrade-grants.sh        (KEEP=1 keeps the cluster)
#          FROM=0.8.3          the chart version installed first, pulled anonymously from the OCI registry
#          TO=local | <ver>    the chart upgraded to: the checkout's chart (default) or an OCI version
#          KYVERNO_CHART=3.9.2 the Kyverno Helm chart (3.9.2 = Kyverno 1.19.2, 3.10.0 = 1.20.0)
#          WINDOW=180          seconds sampled after the upgrade starts (every 2 s)
#          LEGACY_REFUSED=1    Kyverno 1.20+: assert the legacy chart is refused, then a fresh install of TO grants
#          STRICT=1            fail on any gap or UID change (default: report them)
#
# Two triggers in one tenant namespace (a composition with status.childAccess.secretRef and a child
# with the kubeconfig prefix) give four generated objects. Nothing reads a Secret.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-upgrade-grants-e2e}
FROM=${FROM:-0.8.3}
TO=${TO:-local}
KYVERNO_CHART=${KYVERNO_CHART:-3.9.2}
WINDOW=${WINDOW:-180}
WORK=${WORK:-$ROOT/hack/.work/upgrade-grants}
mkdir -p "$WORK"
KCFG="$WORK/kind.kubeconfig"
OCI=oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $*"; }
k() { kubectl --kubeconfig "$KCFG" "$@"; }
SAMPLER= WATCHERS=()
cleanup() {
  touch "$WORK/stop"; [ -n "$SAMPLER" ] && kill "$SAMPLER" 2>/dev/null
  for w in "${WATCHERS[@]:-}"; do [ -n "$w" ] && kill "$w" 2>/dev/null; done
  if [ "${KEEP:-0}" != 1 ]; then kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; rm -f "$KCFG"; fi
}
trap cleanup EXIT INT TERM
command -v jq >/dev/null || { echo "jq is required"; exit 1; }
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then echo "cluster $CLUSTER already exists and is not ours: not touching it"; exit 1; fi
wait_for() { local n=$1; shift; for _ in $(seq "$n"); do "$@" >/dev/null 2>&1 && return 0; sleep 2; done; return 1; }
exists() { k -n "$1" get "$2" "$3" -o name; }
rm -f "$WORK/stop" "$WORK/samples.tsv"

# Anonymous OCI reads: an empty registry config (helm would otherwise use the keychain).
: >"$WORK/empty-registry.json"
export HELM_REGISTRY_CONFIG="$WORK/empty-registry.json"
rm -rf "$WORK/charts" && mkdir -p "$WORK/charts"
helm pull "$OCI" --version "$FROM" -d "$WORK/charts" >/dev/null 2>&1 && pass "pulled chart $FROM" || { fail "pull $FROM"; exit 1; }
FROM_CHART="$WORK/charts/cmp-usage-collector-$FROM.tgz"
if [ "$TO" = local ]; then
  rm -rf "$WORK/to" && cp -r "$ROOT/helm/cmp-usage-collector" "$WORK/to"
  sed -i.bak 's/CHART_VERSION/9.9.9/g' "$WORK/to/Chart.yaml" "$WORK/to/values.yaml" && rm -f "$WORK/to/"*.bak
  TO_CHART="$WORK/to"
else
  helm pull "$OCI" --version "$TO" -d "$WORK/charts" >/dev/null 2>&1 && pass "pulled chart $TO" || { fail "pull $TO"; exit 1; }
  TO_CHART="$WORK/charts/cmp-usage-collector-$TO.tgz"
fi
# Unpullable images: the grants are the subject, not the pods.
VALUES=(-n krateo-system --set showback.url=http://x --set health.clickhouse.existingSecret=x --set childReader.enabled=true --set image.repository=127.0.0.1:1/none)
h() { helm --kubeconfig "$KCFG" "$@"; }
# wait_webhook: Kyverno's policy webhook answers a request. Its Deployments are Ready before its Service serves (a request in between
# is "connection refused"), so a chart install straight after `helm --wait` can fail on the transport, not on the chart. Ask the webhook
# the question the install will: a server-side dry run of a trivial ClusterPolicy, until the answer is anything but a transport error
# (an admission verdict, accepted or refused, is an answer: Kyverno 1.20 refuses the legacy kind, and that is the webhook working).
wait_webhook() {
  local end=$((SECONDS + 120)) out
  while [ "$SECONDS" -lt "$end" ]; do
    out=$(k apply --dry-run=server -f - 2>&1 <<'YAML'
apiVersion: kyverno.io/v1
kind: ClusterPolicy
metadata:
  name: webhook-readiness-probe
spec:
  rules:
    - name: probe
      match:
        any:
          - resources:
              kinds: [ConfigMap]
      validate:
        message: probe
        pattern:
          metadata:
            name: "?*"
YAML
)
    printf '%s' "$out" | grep -qE "connection refused|no endpoints available|connection reset|i/o timeout|context deadline exceeded|EOF|service unavailable" || return 0
    sleep 2
  done
  echo "Kyverno's policy webhook did not answer within 120s; last answer: $(printf '%s' "$out" | tail -2)"
  return 1
}

step "0. cluster, trigger CRDs and triggers, Kyverno $KYVERNO_CHART"
kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 120s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
crd() { # crd GROUP KIND PLURAL VERSION SCOPE
  k apply -f - >/dev/null <<YAML
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: $3.$1}
spec:
  group: $1
  scope: ${5:-Namespaced}
  names: {kind: $2, plural: $3, singular: $(echo "$2" | tr 'A-Z' 'a-z')}
  versions:
    - name: $4
      served: true
      storage: true
      subresources: {status: {}}
      schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}
YAML
}
crd composition.krateo.io SelfserviceKrateo selfservicekrateoes v1-0-0 && crd composition.krateo.io Vcluster vclusters v1-0-0 \
  && crd observability.krateo.io Alert alerts v1alpha1 && pass "CRDs (triggers; the chart's Alert kind, stubbed)" || fail "CRDs"
k create ns krateo-system >/dev/null; k create ns krateo-blueprint-records >/dev/null; k create ns t-a >/dev/null && k label ns t-a krateo.io/tenant=true >/dev/null
k apply -f - >/dev/null <<YAML
apiVersion: composition.krateo.io/v1-0-0
kind: SelfserviceKrateo
metadata: {name: one, namespace: t-a}
spec: {}
---
apiVersion: composition.krateo.io/v1-0-0
kind: Vcluster
metadata: {name: two-vc, namespace: t-a}
spec: {}
YAML
k -n t-a patch selfservicekrateoes.composition.krateo.io one --subresource=status --type=merge -p '{"status":{"childAccess":{"secretRef":{"name":"sec-one"}}}}' >/dev/null
h upgrade --install kyverno kyverno --repo https://kyverno.github.io/kyverno/ --version "$KYVERNO_CHART" -n kyverno --create-namespace --wait --timeout 8m >/dev/null 2>&1 \
  && pass "Kyverno $KYVERNO_CHART installed" || { fail "Kyverno install"; exit 1; }
wait_webhook && pass "Kyverno's policy webhook answers" || { fail "Kyverno's policy webhook is not serving"; exit 1; }

if [ "${LEGACY_REFUSED:-0}" = 1 ]; then
  # Kyverno 1.20 removed execution of the legacy kyverno.io policy types and its webhook refuses them: an upgrade
  # from $FROM cannot exist there. Upgrade the collector BEFORE moving Kyverno to 1.20. Planted expectation: if the
  # refusal ever stops, this step fails and the ordering note must be revisited.
  step "1. Kyverno $KYVERNO_CHART refuses chart $FROM; a fresh $TO install grants"
  if h install t "$FROM_CHART" "${VALUES[@]}" >/dev/null 2>"$WORK/install.err"; then fail "chart $FROM was accepted"
  elif grep -q "removed execution of legacy kyverno.io policy" "$WORK/install.err"; then pass "chart $FROM refused: $(grep -o 'v1[.0-9]* removed execution of legacy kyverno.io policy[a-z ]*' "$WORK/install.err" | head -1)"
  else fail "chart $FROM failed for another reason: $(tail -3 "$WORK/install.err")"; fi
  h uninstall t -n krateo-system >/dev/null 2>&1
  # The refused install may have created the readers namespace, which the uninstall now terminates.
  k wait --for=delete ns/cmp-usage-readers --timeout=120s >/dev/null 2>&1
  h install t "$TO_CHART" "${VALUES[@]}" >/dev/null 2>"$WORK/install.err" && pass "chart $TO installed" || { fail "install $TO: $(tail -3 "$WORK/install.err")"; exit 1; }
  OBJ=(role/t-cmp-usage-collector-child-reader-one rolebinding/t-cmp-usage-collector-child-reader-one role/t-cmp-usage-collector-kubeconfig-two-vc rolebinding/t-cmp-usage-collector-kubeconfig-two-vc)
  all_there() { for o in "${OBJ[@]}"; do k -n t-a get "$o" -o name >/dev/null 2>&1 || return 1; done; }
  wait_for 90 all_there && pass "all four grants generated" || fail "grants not generated"
  role_ok() { k -n t-a get role "$1" -o json | jq -e --arg s "$2" '.rules == [{"apiGroups":[""],"resources":["secrets"],"resourceNames":[$s],"verbs":["get"]}]' >/dev/null; }
  role_ok t-cmp-usage-collector-child-reader-one sec-one && role_ok t-cmp-usage-collector-kubeconfig-two-vc vc-two-vc && pass "exact rules" || fail "rules differ"
  wait_for 60 bash -c "kubectl --kubeconfig '$KCFG' get generatingpolicies -o json | jq -e '[.items[] | select(.status.conditionStatus.ready==true)] | length==2'" && pass "both GeneratingPolicies Ready" || fail "GeneratingPolicies not Ready"
  echo; echo "passed $PASS, failed $FAIL"; [ "$FAIL" = 0 ]; exit $?
fi

step "1. install chart $FROM (legacy ClusterPolicies) and wait for the grants"
h install t "$FROM_CHART" "${VALUES[@]}" >/dev/null 2>"$WORK/install.err" && pass "chart $FROM installed" || { fail "install $FROM: $(tail -3 "$WORK/install.err")"; exit 1; }
# Read first, then test: `kubectl ... | grep -q .` under pipefail fails when grep leaves at the first line and kubectl is still writing
# (SIGPIPE), which made this check pass or fail by timing.
[ -n "$(k get clusterpolicies -o name 2>/dev/null)" ] && pass "the $FROM chart ships legacy ClusterPolicies" || fail "no ClusterPolicy from $FROM"
OBJ=(role/t-cmp-usage-collector-child-reader-one rolebinding/t-cmp-usage-collector-child-reader-one role/t-cmp-usage-collector-kubeconfig-two-vc rolebinding/t-cmp-usage-collector-kubeconfig-two-vc)
all_there() { for o in "${OBJ[@]}"; do k -n t-a get "$o" -o name >/dev/null 2>&1 || return 1; done; }
wait_for 90 all_there && pass "all four grants generated by the legacy policies" || { fail "grants not generated by the legacy policies"; exit 1; }
uids() { k -n t-a get "${OBJ[@]}" -o json | jq -r '.items[] | "\(.kind)/\(.metadata.name)=\(.metadata.uid)"' | sort; }
uids >"$WORK/uids.before"

step "2. sample every 2 s, upgrade to $TO, sample for ${WINDOW}s"
sampler() { # one line per sample: epoch, then per object its UID or -
  while [ ! -f "$WORK/stop" ]; do
    out=$(k -n t-a get role,rolebinding -o json 2>/dev/null) || { sleep 2; continue; }
    line=$(date +%s)
    for o in "${OBJ[@]}"; do
      kind=$(echo "${o%%/*}" | awk '{print toupper(substr($0,1,1)) substr($0,2)}'); [ "$kind" = Rolebinding ] && kind=RoleBinding
      u=$(echo "$out" | jq -r --arg n "${o#*/}" --arg k "$kind" '[.items[] | select(.kind==$k and .metadata.name==$n) | .metadata.uid][0] // "-"')
      line="$line	$u"
    done
    echo "$line" >>"$WORK/samples.tsv"
    sleep 2
  done
}
sampler & SAMPLER=$!
# The exact moments: the API watch of Roles and RoleBindings, every event stamped to the millisecond.
rm -f "$WORK/events.log"
for res in roles rolebindings; do
  k get --raw "/apis/rbac.authorization.k8s.io/v1/namespaces/t-a/$res?watch=1&timeoutSeconds=$((WINDOW + 60))" 2>/dev/null \
    | jq -c --unbuffered '[.type, .object.kind, .object.metadata.name, .object.metadata.uid]' \
    | perl -MTime::HiRes=time -ne 'printf "%.3f %s", time, $_; $|=1' >>"$WORK/events.log" &
  WATCHERS+=($!)
done
sleep 6
T0=$(date +%s)
h upgrade t "$TO_CHART" "${VALUES[@]}" >/dev/null 2>"$WORK/upgrade.err" && pass "upgraded to $TO" || { fail "upgrade: $(tail -3 "$WORK/upgrade.err")"; exit 1; }
TUP=$(date +%s)
sleep "$WINDOW"
touch "$WORK/stop"; wait "$SAMPLER" 2>/dev/null; SAMPLER=

step "3. what the samples show"
echo "samples: $(wc -l <"$WORK/samples.tsv"), upgrade command took $((TUP - T0))s, window ${WINDOW}s after it"
GAPS=0 CHANGED=0
for i in 1 2 3 4; do
  col=$((i + 1))
  r=$(awk -F'\t' -v c=$col -v t0="$T0" '
    { u=$c; if (NR==1) first=u }
    u=="-" { if (!miss) { miss=$1; } back=0 }
    u!="-" { if (miss && !back) back=$1; seen[u]=1 }
    END { n=0; for (x in seen) n++; printf "%s %s %d", (miss? miss-t0 : "none"), (miss? (back? back-t0 : "never") : "none"), n }' "$WORK/samples.tsv")
  set -- $r
  name=${OBJ[$((i - 1))]}
  if [ "$1" = none ]; then echo "  $name: never missing, $3 distinct UID(s)"
  else GAPS=$((GAPS + 1)); echo "  $name: first missing at T+$1s, back at T+$2s (about $( [ "$2" = never ] && echo "forever" || echo "$(( $2 - $1 ))s" )), $3 distinct UID(s)"; fi
  [ "$3" -gt 1 ] && CHANGED=$((CHANGED + 1))
done
echo "API watch events after the upgrade began (DELETED then ADDED = a generated object replaced):"
awk -v t0="$T0" '$1 >= t0' "$WORK/events.log" | jq -r -s 'map(select(.[0]!="MODIFIED"))' >/dev/null 2>&1
awk -v t0="$T0" '{ ts=$1; $1=""; if (ts >= t0 && $0 !~ /MODIFIED/) print ts, $0 }' "$WORK/events.log" | sort | sed 's/^/  /'
echo "replacement gaps (DELETED to the next ADDED of the same name, seconds):"
LC_ALL=C awk -v t0="$T0" '{ ts=$1; $1=""; gsub(/[\[\]" ]/,""); split($0,a,","); type=a[1]; name=a[2] "/" a[3]; if (ts < t0) next;
  if (type=="DELETED") del[name]=ts; else if (type=="ADDED" && (name in del)) { printf "  %s: %.3f s\n", name, ts-del[name]; delete del[name] } }
  END { for (n in del) printf "  %s: deleted, never re-added\n", n }' "$WORK/events.log"
echo "objects with a gap: $GAPS of 4; objects whose UID changed: $CHANGED of 4"
if [ "${STRICT:-0}" = 1 ]; then [ "$GAPS" = 0 ] && [ "$CHANGED" = 0 ] && pass "no gap, no UID change" || fail "gap or UID change (STRICT)"; fi

step "4. end state"
all_there && pass "all four grants exist" || fail "a grant is missing at the end"
role_ok() { k -n t-a get role "$1" -o json | jq -e --arg s "$2" '.rules == [{"apiGroups":[""],"resources":["secrets"],"resourceNames":[$s],"verbs":["get"]}]' >/dev/null; }
role_ok t-cmp-usage-collector-child-reader-one sec-one && role_ok t-cmp-usage-collector-kubeconfig-two-vc vc-two-vc && pass "exact rules: get on sec-one and on vc-two-vc only" || fail "rules differ"
[ -n "$(k get clusterpolicies -o name 2>/dev/null)" ] && fail "a legacy ClusterPolicy remains" || pass "no legacy ClusterPolicy remains"
wait_for 60 bash -c "kubectl --kubeconfig '$KCFG' get generatingpolicies -o json | jq -e '[.items[] | select(.status.conditionStatus.ready==true)] | length==2'" && pass "both GeneratingPolicies Ready" || fail "GeneratingPolicies not Ready"
uids >"$WORK/uids.after"; diff -q "$WORK/uids.before" "$WORK/uids.after" >/dev/null && echo "UIDs at the end equal the UIDs before the upgrade" || echo "UIDs at the end differ from before the upgrade"
echo; echo "passed $PASS, failed $FAIL"; [ "$FAIL" = 0 ]
