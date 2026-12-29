#!/usr/bin/env bash
# The kind proof of templates/child-reader-platform-grant.yaml with ONLY the rights that file gives Kyverno: the chart is installed from
# a copy that holds no other grant (the other two grants would give Kyverno rights this one must not need). Real Helm install,
# upgrade from the release that generated a Role per composition, and rollback.
#
#   usage: bash hack/kind/e2e-platform-grant.sh        (KEEP=1 keeps the cluster; OLD_REF is the release upgraded from, default 0.14.0)
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-platform-grant-e2e}
KYVERNO_CHART=${KYVERNO_CHART:-3.9.2}
OLD_REF=${OLD_REF:-0.14.0}
# a fresh directory on every run: nothing is ever deleted from it
WORK=$(mktemp -d)
KCFG="$WORK/kind.kubeconfig"
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $*"; }
k() { kubectl --kubeconfig "$KCFG" "$@"; }
h() { helm --kubeconfig "$KCFG" "$@"; }
cleanup() { if [ "${KEEP:-0}" != 1 ]; then kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; fi; }
trap cleanup EXIT INT TERM
command -v jq >/dev/null || { echo "jq is required"; exit 1; }
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then echo "cluster $CLUSTER already exists and is not ours: not touching it"; exit 1; fi
wait_for() { local n=$1; shift; for _ in $(seq "$n"); do "$@" >/dev/null 2>&1 && return 0; sleep 2; done; return 1; }

# Kyverno's chart binds the built-in `view` role to its controllers by default, which already reads pods: switched off, so that the
# proof is of the rights in the one file.
step "0. cluster, a composition CRD (the old release's trigger), namespaces, Kyverno"
kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 120s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
k apply -f - >/dev/null <<YAML
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: selfservicekrateoes.composition.krateo.io}
spec:
  group: composition.krateo.io
  scope: Namespaced
  names: {kind: SelfserviceKrateo, plural: selfservicekrateoes, singular: selfservicekrateo}
  versions:
    - name: v1-0-0
      served: true
      storage: true
      schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}
YAML
k wait --for=condition=Established crd/selfservicekrateoes.composition.krateo.io --timeout=60s >/dev/null && pass "composition CRD" || fail "composition CRD"
tenant_ns() { k create ns "$1" >/dev/null && k label ns "$1" krateo.io/tenant=true >/dev/null; }
tenant_ns t-old; k create ns plain >/dev/null; k create ns krateo-system >/dev/null
k apply -f - >/dev/null <<YAML
apiVersion: composition.krateo.io/v1-0-0
kind: SelfserviceKrateo
metadata: {name: pre, namespace: t-old}
spec: {}
YAML
h upgrade --install kyverno kyverno --repo https://kyverno.github.io/kyverno/ --version "$KYVERNO_CHART" \
  -n kyverno --create-namespace --wait --timeout 8m --set admissionController.rbac.createViewRoleBinding=false \
  --set backgroundController.rbac.createViewRoleBinding=false --set reportsController.rbac.createViewRoleBinding=false >/dev/null 2>&1 && pass "Kyverno $KYVERNO_CHART installed" || { fail "Kyverno install"; exit 1; }
bash "$ROOT/hack/wait-kyverno-ready.sh" kubectl --kubeconfig "$KCFG" && pass "Kyverno serves" || { fail "Kyverno does not serve"; exit 1; }

# only_grant SOURCE TARGET: a chart at TARGET that renders SOURCE's platform grant and nothing else.
only_grant() {
  mkdir -p "$2/templates" && cp "$1/values.yaml" "$1/values.schema.json" "$2/" && cp "$1/templates/_helpers.tpl" "$1/templates/child-reader-platform-grant.yaml" "$2/templates/" \
    && sed 's/CHART_VERSION/0.0.0-kind/g' "$1/Chart.yaml" >"$2/Chart.yaml"
}
mkdir -p "$WORK/src" && git -C "$ROOT" archive "$OLD_REF" helm/cmp-usage-collector | tar x -C "$WORK/src" \
  && only_grant "$ROOT/helm/cmp-usage-collector" "$WORK/new" && only_grant "$WORK/src/helm/cmp-usage-collector" "$WORK/old" || { fail "VOID: charts"; exit 1; }
# release CHART [--set ...]
release() { local chart=$1; shift; h upgrade --install t "$chart" -n krateo-system --set showback.url=http://x --set childReader.enabled=true \
  --set 'childReader.platformPrograms.selectors[0]=app=example' "$@" >"$WORK/helm.log" 2>&1 || { tail -5 "$WORK/helm.log"; return 1; }; }

READER=system:serviceaccount:krateo-system:t-cmp-usage-collector-child-reader
NAME=t-cmp-usage-collector-child-reader-platform
# allowed USER NAMESPACE VERB GROUP RESOURCE: the API server's own answer, group spelled out
allowed() { printf '{"apiVersion":"authorization.k8s.io/v1","kind":"SubjectAccessReview","spec":{"user":"%s","resourceAttributes":{"namespace":"%s","verb":"%s","group":"%s","resource":"%s"}}}' "$@" \
  | k create -f - -o jsonpath='{.status.allowed}' 2>/dev/null; }
is() { [ "$(allowed "$@")" = true ]; }
isnt() { [ "$(allowed "$@")" = false ]; }
ours() { k get role,rolebinding,clusterrolebinding -A -o json | jq -r '.items[] | select(.metadata.name | startswith("t-cmp-usage-collector-")) | "\(.kind) \(.metadata.namespace // "-") \(.metadata.name)"'; }
bindings() { k get rolebinding -A -o json | jq --arg n "$NAME" '[.items[]|select(.metadata.name==$n)]|length'; }
has() { k -n "$1" get rolebinding "$NAME" -o name; }
hasnt() { ! k -n "$1" get rolebinding "$NAME" -o name; }
none_bound() { [ "$(bindings)" = 0 ]; }
old_gone() { ! k -n t-old get role "$NAME-pre" && ! k -n t-old get rolebinding "$NAME-pre"; }
one_subject() { [ "$(k -n t-new get rolebinding "$NAME" -o json | jq '.subjects|length')" = 1 ]; }

step "1. the release before: a Role per composition"
isnt "$READER" t-old list '' pods && pass "control: the reader cannot list pods before" || fail "control"
release "$WORK/old" && pass "installed $OLD_REF (platform grant only)" || { fail "install old"; exit 1; }
wait_for 90 k -n t-old get role "$NAME-pre" && pass "old: the Role of the existing composition" || fail "old: no Role (the upgrade below then proves nothing)"

step "2. upgrade"
release "$WORK/new" && pass "upgraded" || { fail "upgrade"; exit 1; }
BG=system:serviceaccount:kyverno:kyverno-background-controller
isnt "$BG" t-old list '' pods && isnt "$BG" t-old list '' persistentvolumeclaims && pass "Kyverno itself cannot list pods or claims" || fail "Kyverno still lists pods or claims: the proof below is not of these rights"
wait_for 90 has t-old && pass "existing tenant namespace: RoleBinding generated" || fail "existing tenant namespace: no RoleBinding (is bind enough?)"
wait_for 90 old_gone && pass "upgrade: no Role or RoleBinding of the old release is left" || fail "upgrade: old objects left: $(ours | tr '\n' ';')"
k -n t-old get rolebinding "$NAME" -o json | jq -e --arg n "$NAME" '(.roleRef=={"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":$n}) and (.subjects==[{"kind":"ServiceAccount","name":"t-cmp-usage-collector-child-reader","namespace":"krateo-system"}])' >/dev/null \
  && pass "the binding is the fixed ClusterRole to the reader's account" || fail "binding shape"
wait_for 30 is "$READER" t-old list '' pods && is "$READER" t-old list '' persistentvolumeclaims && pass "the reader lists pods and claims there" || fail "reader cannot list"
isnt "$READER" t-old list metrics.k8s.io pods && isnt "$READER" t-old list '' secrets && isnt "$READER" t-old delete '' pods && pass "no use figures while off, no Secrets, no writing" || fail "broader than declared"

step "3. new namespace, scope"
tenant_ns t-new && wait_for 90 has t-new && wait_for 30 is "$READER" t-new list '' pods && pass "new tenant namespace: granted" || fail "new tenant namespace: not granted"
[ "$(ours | grep -c '^RoleBinding')" = 2 ] && [ "$(ours | grep -cv '^RoleBinding')" = 0 ] && pass "two RoleBindings, no Role, no ClusterRoleBinding" || fail "unexpected objects: $(ours | tr '\n' ';')"
hasnt plain >/dev/null 2>&1 && isnt "$READER" plain list '' pods && isnt "$READER" kube-system list '' pods && isnt "$READER" krateo-system list '' pods && pass "nothing in a namespace without the label" || fail "grant outside tenants"
k create ns t-later >/dev/null; sleep 5; k label ns t-later krateo.io/tenant=true >/dev/null
wait_for 90 has t-later && pass "a namespace labelled after its creation is granted" || fail "labelled later: not granted"

step "4. a tenant's administrator"
k -n t-new create rolebinding adm --clusterrole=admin --user=ann >/dev/null
wait_for 30 is ann t-new list '' pods && pass "control: ann administers t-new" || fail "control: ann"
isnt ann t-old create rbac.authorization.k8s.io rolebindings && isnt ann t-old list '' pods && isnt ann '' patch '' namespaces \
  && isnt ann '' update rbac.authorization.k8s.io clusterroles && isnt ann '' create rbac.authorization.k8s.io clusterrolebindings \
  && pass "ann can neither label a namespace, change the ClusterRole, bind cluster-wide, nor act in another namespace" || fail "ann can reach further"
k -n t-new patch rolebinding "$NAME" --type=json -p '[{"op":"add","path":"/subjects/-","value":{"kind":"User","apiGroup":"rbac.authorization.k8s.io","name":"eve"}}]' >/dev/null
wait_for 60 one_subject && pass "an added subject is taken out again" || fail "an added subject stays"

step "5. use figures switch the fixed role"
release "$WORK/new" --set childReader.useFigures=report && wait_for 30 is "$READER" t-old list metrics.k8s.io pods && pass "report: pod metrics readable through the same binding" || fail "report"
release "$WORK/new" && wait_for 30 isnt "$READER" t-old list metrics.k8s.io pods && pass "off again: taken back" || fail "off"

step "6. the label is taken away"
k label ns t-new krateo.io/tenant- >/dev/null
wait_for 90 hasnt t-new && isnt "$READER" t-new list '' pods && pass "label removed: the grant is gone" || fail "label removed: the grant stays"
has t-old >/dev/null 2>&1 && pass "control: the other namespace keeps its grant" || fail "control: t-old lost its grant"
k label ns t-new krateo.io/tenant=true >/dev/null && wait_for 90 has t-new && pass "label back: granted again" || fail "label back"
k label ns t-new krateo.io/tenant=false --overwrite >/dev/null && wait_for 90 hasnt t-new && pass "label set to false: the grant is gone" || fail "label false: the grant stays"
k label ns t-new krateo.io/tenant=true --overwrite >/dev/null

step "7. the policy is taken away (selectors emptied)"
release "$WORK/new" --set 'childReader.platformPrograms.selectors=null' && wait_for 120 none_bound && pass "no selectors: every RoleBinding is gone" || fail "bindings left: $(ours | tr '\n' ';')"
isnt "$READER" t-old list '' pods && pass "and the reader cannot list" || fail "the reader still lists"
release "$WORK/new" && wait_for 90 has t-old && pass "selectors again: granted again" || fail "selectors again"

step "8. way back"
release "$WORK/old" && pass "back to $OLD_REF" || fail "way back: helm"
wait_for 120 k -n t-old get role "$NAME-pre" && pass "way back: the Role of the old release is there again" || fail "way back: no Role"
wait_for 120 none_bound && pass "way back: no binding of the new release is left" || fail "way back: bindings left: $(ours | tr '\n' ';')"

echo; echo "passed $PASS, failed $FAIL"
if [ "$FAIL" -gt 0 ]; then k -n kyverno logs -l app.kubernetes.io/component=background-controller --tail=60 2>/dev/null | cut -c1-300; k get generatingpolicies -o json 2>/dev/null | jq -c '.items[].status' | cut -c1-600; exit 1; fi
