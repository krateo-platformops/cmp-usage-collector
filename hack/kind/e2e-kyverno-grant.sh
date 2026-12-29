#!/usr/bin/env bash
# The kind proof of the chart's Kyverno grants (templates/child-reader-secret-grant.yaml and
# templates/kyverno-kubeconfig-grant.yaml), as real policies.kyverno.io/v1 GeneratingPolicies on a
# real Kyverno, on a disposable plain kind cluster. No tenant, no credential: the trigger objects
# are minimal CRs and nothing here reads a Secret.
#
#   usage: ~/krateo/heavy.sh bash hack/kind/e2e-kyverno-grant.sh        (KEEP=1 keeps the cluster)
#          KYVERNO_CHART=3.10.0 ...     the Kyverno Helm chart to test (default 3.9.2 = Kyverno 1.19.2)
#
# Proves, per policy (child reader: Role+RoleBinding named after the composition, `get` on exactly
# the Secret status.childAccess.secretRef.name, bound to the reader's ServiceAccount; collector:
# `get` on vc-<vcluster>, bound to the collector's ServiceAccount):
#   control   a trigger that exists before the policies has no grant (so every later PASS is the
#             policy's doing: with the policy absent this script fails);
#   existing  generateExisting: applying the policies grants the pre-existing trigger;
#   scope     a trigger in a namespace without krateo.io/tenant=true gets nothing; a child-reader
#             trigger without status.childAccess.secretRef.name gets nothing;
#   create    a new trigger gets the grant, with the chart's labels (plus the ones Kyverno adds itself);
#   sync      renaming the Secret in status updates the Role in place (same UID); deleting the
#             trigger removes both downstream objects;
#   flip      a CRD version flip (v1-0-1 added and stored, v1-0-0 unserved) with no Kyverno restart: a new
#             trigger at the new version is granted, an existing one's status update reaches its Role,
#             and both policies stay Ready;
#   no secret read   the grant itself holds `get` on named Secrets only (verified from the objects).
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-kyverno-grant-e2e}
KYVERNO_CHART=${KYVERNO_CHART:-3.9.2}
WORK=${WORK:-$ROOT/hack/.work/kyverno-grant}
mkdir -p "$WORK"
KCFG="$WORK/kind.kubeconfig"
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $*"; }
k() { kubectl --kubeconfig "$KCFG" "$@"; }
cleanup() { if [ "${KEEP:-0}" != 1 ]; then kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; rm -f "$KCFG"; fi; }
trap cleanup EXIT INT TERM
command -v jq >/dev/null || { echo "jq is required"; exit 1; }
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then echo "cluster $CLUSTER already exists and is not ours: not touching it"; exit 1; fi

# wait SECONDS CMD...: poll until CMD succeeds.
wait_for() { local n=$1; shift; for _ in $(seq "$n"); do "$@" >/dev/null 2>&1 && return 0; sleep 2; done; return 1; }
# absent_for SECONDS CMD...: CMD (an existence check) must keep failing for the whole window.
absent_for() { local n=$1; shift; for _ in $(seq "$n"); do "$@" >/dev/null 2>&1 && return 1; sleep 2; done; return 0; }
exists() { k -n "$1" get "$2" "$3" -o name; }

step "0. cluster"
kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 120s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
step "1. trigger CRDs, tenant namespaces and triggers (before Kyverno and the policies)"
crd() { # crd KIND PLURAL
  k apply -f - >/dev/null <<YAML
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: $2.composition.krateo.io}
spec:
  group: composition.krateo.io
  scope: Namespaced
  names: {kind: $1, plural: $2, singular: $(echo "$1" | tr 'A-Z' 'a-z')}
  versions:
    - name: v1-0-0
      served: true
      storage: true
      subresources: {status: {}}
      schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}
YAML
}
crd SelfserviceKrateo selfservicekrateoes && crd Vcluster vclusters && k wait --for=condition=Established crd/selfservicekrateoes.composition.krateo.io crd/vclusters.composition.krateo.io --timeout=60s >/dev/null && pass "trigger CRDs" || fail "trigger CRDs"
k create ns t-a >/dev/null && k label ns t-a krateo.io/tenant=true >/dev/null
k create ns plain >/dev/null
# comp KIND PLURAL NS NAME [SECRET]: the trigger; SECRET goes in status.childAccess.secretRef.name.
comp() {
  k apply -f - >/dev/null <<YAML
apiVersion: composition.krateo.io/${VER:-v1-0-0}
kind: $1
metadata: {name: $4, namespace: $3}
spec: {}
YAML
  if [ -n "${5:-}" ]; then k -n "$3" patch "$2.composition.krateo.io" "$4" --subresource=status --type=merge -p "{\"status\":{\"childAccess\":{\"secretRef\":{\"name\":\"$5\"}}}}" >/dev/null; fi
}
comp SelfserviceKrateo selfservicekrateoes t-a pre sec-pre
comp Vcluster vclusters t-a pre-vc

step "1b. Kyverno chart $KYVERNO_CHART"
# After the trigger CRDs, as on a platform: Kyverno resolves a policy's wildcard API versions from the
# discovery it holds, so a CRD created after Kyverno started is not seen until Kyverno restarts.
helm --kubeconfig "$KCFG" upgrade --install kyverno kyverno --repo https://kyverno.github.io/kyverno/ --version "$KYVERNO_CHART" \
  -n kyverno --create-namespace --wait --timeout 8m >/dev/null 2>&1 && pass "Kyverno $KYVERNO_CHART installed" || { fail "Kyverno install"; exit 1; }
# Installed is not serving: the policies below are applied through Kyverno's webhook (hack/wait-kyverno-ready.sh).
bash "$ROOT/hack/wait-kyverno-ready.sh" kubectl --kubeconfig "$KCFG" && pass "Kyverno serves (controller, endpoint, policy webhook)" || { fail "Kyverno does not serve"; exit 1; }
k get crd generatingpolicies.policies.kyverno.io -o json | jq -e '[.spec.versions[] | select(.name=="v1" and .served)] | length==1' >/dev/null \
  && pass "policies.kyverno.io/v1 GeneratingPolicy is served" || fail "GeneratingPolicy v1 not served"

# The control: with Kyverno running and no policy, the pre-existing triggers have no grant.
if absent_for 10 exists t-a role t-cmp-usage-collector-child-reader-pre && absent_for 1 exists t-a role t-cmp-usage-collector-kubeconfig-pre-vc; then
  pass "control: no grant exists before the policies"; else fail "control: a grant exists without the policies"; fi

step "2. the chart's policies, rendered from the chart"
rm -rf "$WORK/chart" && cp -r "$ROOT/helm/cmp-usage-collector" "$WORK/chart"
sed -i.bak 's/CHART_VERSION/0.0.0-kind/g' "$WORK/chart/Chart.yaml" "$WORK/chart/values.yaml" && rm -f "$WORK/chart/"*.bak
helm template t "$WORK/chart" -n krateo-system --set showback.url=http://x --set health.clickhouse.existingSecret=x \
  --set childReader.enabled=true >"$WORK/render.yaml" || { fail "helm template"; exit 1; }
grep -q '^apiVersion: kyverno.io/' "$WORK/render.yaml" && fail "the chart renders a legacy kyverno.io/v1 object" || pass "no legacy kyverno.io/v1 object rendered"
k create ns krateo-system >/dev/null 2>&1
# Only what Kyverno needs: the two grant templates (each is a policy and its aggregated ClusterRole).
helm template t "$WORK/chart" -n krateo-system --set showback.url=http://x --set health.clickhouse.existingSecret=x --set childReader.enabled=true \
  --show-only templates/child-reader-secret-grant.yaml --show-only templates/kyverno-kubeconfig-grant.yaml >"$WORK/grants.yaml" || { fail "helm template grants"; exit 1; }
[ "$(grep -c '^kind: GeneratingPolicy' "$WORK/grants.yaml")" = 2 ] && [ "$(grep -c '^kind: ClusterRole$' "$WORK/grants.yaml")" = 4 ] \
  && pass "two policies and four aggregated ClusterRoles (background, reports) rendered" || fail "grant templates rendered $(grep -c '^kind: GeneratingPolicy' "$WORK/grants.yaml") policies, $(grep -c '^kind: ClusterRole$' "$WORK/grants.yaml") roles"
k apply -f "$WORK/grants.yaml" >/dev/null && pass "policies and aggregation applied" || { fail "apply"; exit 1; }
wait_for 60 bash -c "kubectl --kubeconfig '$KCFG' get generatingpolicies -o json | jq -e '[.items[] | select(.status.conditionStatus.ready==true)] | length==2'" && pass "both policies Ready" || fail "policies not Ready"

step "3. existing triggers (generateExisting)"
CR=t-cmp-usage-collector-child-reader-pre
wait_for 90 exists t-a role "$CR" && wait_for 30 exists t-a rolebinding "$CR" && pass "child reader: Role and RoleBinding for the pre-existing composition" || fail "child reader: no grant for the pre-existing composition"
wait_for 60 exists t-a role t-cmp-usage-collector-kubeconfig-pre-vc && wait_for 30 exists t-a rolebinding t-cmp-usage-collector-kubeconfig-pre-vc && pass "collector: Role and RoleBinding for the pre-existing child" || fail "collector: no grant for the pre-existing child"

# The exact shape. role_ok NS NAME SECRET; rb_ok NS NAME ROLE SA SANS.
role_ok() { k -n "$1" get role "$2" -o json | jq -e --arg s "$3" '
  (.rules == [{"apiGroups":[""],"resources":["secrets"],"resourceNames":[$s],"verbs":["get"]}])
  and (.metadata.labels | with_entries(select(.key | startswith("generate.kyverno.io/") | not)) == {"app.kubernetes.io/instance":"t","app.kubernetes.io/managed-by":"kyverno","app.kubernetes.io/name":"cmp-usage-collector"})' >/dev/null; }
rb_ok() { k -n "$1" get rolebinding "$2" -o json | jq -e --arg r "$2" --arg sa "$3" '
  (.roleRef == {"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":$r})
  and (.subjects == [{"kind":"ServiceAccount","name":$sa,"namespace":"krateo-system"}])
  and (.metadata.labels | with_entries(select(.key | startswith("generate.kyverno.io/") | not)) == {"app.kubernetes.io/instance":"t","app.kubernetes.io/managed-by":"kyverno","app.kubernetes.io/name":"cmp-usage-collector"})' >/dev/null; }
role_ok t-a "$CR" sec-pre && rb_ok t-a "$CR" t-cmp-usage-collector-child-reader && pass "child reader grant: get on exactly sec-pre, bound to the reader's ServiceAccount, the chart's labels plus Kyverno's own" || fail "child reader grant shape"
KC=t-cmp-usage-collector-kubeconfig-pre-vc
role_ok t-a "$KC" vc-pre-vc && rb_ok t-a "$KC" cmp-usage-collector && pass "collector grant: get on exactly vc-pre-vc, bound to the collector's ServiceAccount, the chart's labels plus Kyverno's own" || fail "collector grant shape"

step "4. new triggers, scope"
comp SelfserviceKrateo selfservicekrateoes t-a live sec-live
comp Vcluster vclusters t-a live-vc
comp SelfserviceKrateo selfservicekrateoes t-a nosecret
comp SelfserviceKrateo selfservicekrateoes plain outside sec-out
comp Vcluster vclusters plain outside-vc
CL=t-cmp-usage-collector-child-reader-live
wait_for 60 exists t-a rolebinding "$CL" && role_ok t-a "$CL" sec-live && rb_ok t-a "$CL" t-cmp-usage-collector-child-reader && pass "create: a new composition is granted its own Secret" || fail "create: child reader grant"
wait_for 60 exists t-a rolebinding t-cmp-usage-collector-kubeconfig-live-vc && role_ok t-a t-cmp-usage-collector-kubeconfig-live-vc vc-live-vc && rb_ok t-a t-cmp-usage-collector-kubeconfig-live-vc cmp-usage-collector && pass "create: a new child is granted its own kubeconfig" || fail "create: collector grant"
absent_for 8 exists t-a role t-cmp-usage-collector-child-reader-nosecret && pass "scope: no status.childAccess.secretRef.name, no grant" || fail "scope: a grant without a secret name"
if absent_for 8 exists plain role t-cmp-usage-collector-child-reader-outside && absent_for 1 exists plain role t-cmp-usage-collector-kubeconfig-outside-vc; then
  pass "scope: a namespace without krateo.io/tenant=true gets nothing"; else fail "scope: a grant in an untenanted namespace"; fi
[ "$(k get role,rolebinding -A -o json | jq '[.items[] | select(.metadata.name | startswith("t-cmp-usage-collector-")) | select(.metadata.namespace != "t-a")] | length')" = 0 ] \
  && pass "scope: every grant is in the trigger's own tenant namespace" || fail "scope: a grant outside the tenant namespace"

step "5. synchronize"
UID1=$(k -n t-a get role "$CL" -o jsonpath='{.metadata.uid}')
k -n t-a patch selfservicekrateoes.composition.krateo.io live --subresource=status --type=merge -p '{"status":{"childAccess":{"secretRef":{"name":"sec-rotated"}}}}' >/dev/null
wait_for 60 role_ok t-a "$CL" sec-rotated && [ "$(k -n t-a get role "$CL" -o jsonpath='{.metadata.uid}')" = "$UID1" ] \
  && pass "sync: a renamed Secret updates the Role in place (same UID)" || fail "sync: the Role did not follow the status"
k -n t-a delete selfservicekrateoes.composition.krateo.io live >/dev/null && k -n t-a delete vclusters.composition.krateo.io live-vc >/dev/null
wait_for 60 bash -c "! kubectl --kubeconfig '$KCFG' -n t-a get role $CL >/dev/null 2>&1 && ! kubectl --kubeconfig '$KCFG' -n t-a get rolebinding $CL >/dev/null 2>&1 && ! kubectl --kubeconfig '$KCFG' -n t-a get role t-cmp-usage-collector-kubeconfig-live-vc >/dev/null 2>&1 && ! kubectl --kubeconfig '$KCFG' -n t-a get rolebinding t-cmp-usage-collector-kubeconfig-live-vc >/dev/null 2>&1" \
  && pass "sync: deleting the trigger removes its Role and RoleBinding" || fail "sync: downstream objects outlived the trigger"

step "6. nothing broader than named Secrets"
k get role,rolebinding -A -o json | jq -e '[.items[] | select(.metadata.name | startswith("t-cmp-usage-collector-")) | select(.kind=="Role") | .rules[] | select((.resourceNames | length) != 1 or .verbs != ["get"])] | length == 0' >/dev/null \
  && pass "every generated Role is one resourceName, verb get" || fail "a generated Role is broader than one named Secret"


step "7. the platform programs' grant (childReader.platformPrograms.selectors): per tenant namespace, list only"
pgrant() { # useFigures
  helm template t "$WORK/chart" -n krateo-system --set showback.url=http://x --set health.clickhouse.existingSecret=x --set childReader.enabled=true \
    --set 'childReader.platformPrograms.selectors[0]=app=example' --set childReader.useFigures="$1" --show-only templates/child-reader-platform-grant.yaml >"$WORK/platform.yaml" \
    && k apply -f "$WORK/platform.yaml" >/dev/null; }
READER=system:serviceaccount:krateo-system:t-cmp-usage-collector-child-reader
can() { k auth can-i "$1" "$2" --as="$READER" -n "$3" 2>/dev/null; }
# The test cluster serves no metrics.k8s.io, and `kubectl auth can-i` then asks about a resource that does not exist and always
# answers no: ask the API server with the group spelled out.
metrics_allowed() { # yes|no
  [ "$(printf '{"apiVersion":"authorization.k8s.io/v1","kind":"SubjectAccessReview","spec":{"user":"%s","resourceAttributes":{"namespace":"t-a","verb":"list","group":"metrics.k8s.io","resource":"pods"}}}' "$READER" \
    | k create -f - -o jsonpath='{.status.allowed}' 2>/dev/null)" = "$([ "$1" = yes ] && echo true || echo false)" ]; }
PR=t-cmp-usage-collector-child-reader-platform-pre
[ "$(can list pods t-a)" = no ] && pass "control: the reader cannot list pods of the tenant namespace before the policy" || fail "control: the reader already lists pods"
pgrant off && wait_for 90 exists t-a rolebinding "$PR" && pass "platform programs: Role and RoleBinding for an existing composition" || fail "platform programs: no grant"
[ "$(can list pods t-a)" = yes ] && [ "$(can list persistentvolumeclaims t-a)" = yes ] && pass "platform programs: pods and claims can be listed in the tenant namespace" || fail "platform programs: not listable"
[ "$(can list pods plain)" = no ] && [ "$(can list pods kube-system)" = no ] && pass "platform programs: not in a namespace that is no tenant's" || fail "platform programs: listable outside tenants"
[ "$(can list secrets t-a)" = no ] && [ "$(can delete pods t-a)" = no ] && metrics_allowed no && pass "platform programs: no Secrets, no writing, and no use figures while they are off" || fail "platform programs: broader than declared"
took() { local from=$SECONDS; wait_for 120 "$@" || return 1; echo "NOTE  after $((SECONDS - from)) s: $*"; }
pgrant report && took metrics_allowed yes \
  && pass "platform programs: switching use figures on reaches the existing grant" || fail "platform programs: the existing grant did not gain pod metrics"
# Only a right that has arrived can be taken back.
metrics_allowed yes && pgrant off && took metrics_allowed no \
  && pass "platform programs: and off again takes it back" || fail "platform programs: pod metrics stayed granted, or had never arrived"

step "8. a CRD version flip with no Kyverno restart (a blueprint bump adds a served version, then unserves the old one)"
# Both policies are Ready on v1-0-0 here. Add v1-0-1 (storage moves to it), then set v1-0-0 served=false,
# as core-provider does on every blueprint bump.
sch='{"openAPIV3Schema":{"type":"object","x-kubernetes-preserve-unknown-fields":true}}'
flip() { # flip PLURAL
  k patch crd "$1.composition.krateo.io" --type=json -p "[{\"op\":\"replace\",\"path\":\"/spec/versions/0/storage\",\"value\":false},{\"op\":\"add\",\"path\":\"/spec/versions/-\",\"value\":{\"name\":\"v1-0-1\",\"served\":true,\"storage\":true,\"subresources\":{\"status\":{}},\"schema\":$sch}}]" >/dev/null || return 1
  sleep 20
  k patch crd "$1.composition.krateo.io" --type=json -p '[{"op":"replace","path":"/spec/versions/0/served","value":false}]' >/dev/null
}
flip selfservicekrateoes && flip vclusters && pass "CRDs: v1-0-1 served and stored, v1-0-0 unserved" || fail "CRD flip"
sleep 45
VER=v1-0-1 comp SelfserviceKrateo selfservicekrateoes t-a flip sec-flip
VER=v1-0-1 comp Vcluster vclusters t-a flip-vc
wait_for 60 exists t-a rolebinding t-cmp-usage-collector-child-reader-flip && role_ok t-a t-cmp-usage-collector-child-reader-flip sec-flip \
  && pass "flip: a NEW composition at v1-0-1 is granted" || fail "flip: no grant for a new composition at v1-0-1"
wait_for 60 exists t-a rolebinding t-cmp-usage-collector-child-reader-platform-flip \
  && pass "flip: a NEW composition at v1-0-1 gets the platform programs' grant" || fail "flip: no platform programs' grant for a new composition at v1-0-1"
wait_for 60 exists t-a rolebinding t-cmp-usage-collector-kubeconfig-flip-vc && role_ok t-a t-cmp-usage-collector-kubeconfig-flip-vc vc-flip-vc \
  && pass "flip: a NEW child at v1-0-1 is granted" || fail "flip: no kubeconfig grant for a new child at v1-0-1"
k -n t-a patch selfservicekrateoes.composition.krateo.io pre --subresource=status --type=merge -p '{"status":{"childAccess":{"secretRef":{"name":"sec-flipped"}}}}' >/dev/null
wait_for 60 role_ok t-a "$CR" sec-flipped && pass "flip: an EXISTING composition's status update reaches its Role" || fail "flip: an existing composition's Role did not follow"
k get generatingpolicies -o json | jq -e '[.items[] | select(.status.conditionStatus.ready==true)] | length==3' >/dev/null \
  && pass "flip: all three policies still Ready" || fail "flip: a policy is no longer Ready"

echo; echo "passed $PASS, failed $FAIL"
if [ "$FAIL" -gt 0 ]; then k -n kyverno logs -l app.kubernetes.io/component=background-controller --tail=40 2>/dev/null | cut -c1-300; exit 1; fi
