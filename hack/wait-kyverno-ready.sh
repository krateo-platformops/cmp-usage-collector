#!/usr/bin/env bash
# Same file as hack/wait-kyverno-ready.sh of krateo-blueprints/krateo-selfservice-blueprint.
# Waits until Kyverno SERVES, not until `helm install --wait` returns: the admission controller is Available, the webhook Service
# (kyverno-svc) has a ready endpoint, and the policy-validation webhook answers a server-side dry run of a trivial policy. A kind
# workflow that applies a policy or a chart with policies right after the install otherwise races the webhook and sees
# "connection refused" on validate-policy.kyverno.svc. Every wait is bounded and names what it waited for; there is no retry of the
# caller's install.
#
# Usage: hack/wait-kyverno-ready.sh <kubectl command and its global flags...>
#   e.g. hack/wait-kyverno-ready.sh kubectl --kubeconfig "$kc" --context "kind-$cluster"
#        hack/wait-kyverno-ready.sh --self-test
set -uo pipefail

if [ "${1:-}" = "--self-test" ]; then
  # The script must fail, by name, when kubectl cannot reach a deployment: a stub kubectl that always fails, with short bounds.
  d="$(mktemp -d)"; trap 'rm -rf "$d"' EXIT
  printf '#!/bin/sh
exit 1
' > "$d/kubectl"; chmod +x "$d/kubectl"
  if out=$(KYVERNO_WAIT_DEPLOYMENT_S=1 KYVERNO_WAIT_ENDPOINT_S=1 KYVERNO_WAIT_WEBHOOK_S=1 bash "$0" "$d/kubectl" 2>&1); then
    echo "self-test: a kubectl that fails everywhere was accepted"; exit 1
  fi
  case "$out" in *"admission controller is not Available"*) echo "self-test ok";; *) echo "self-test: wrong message: $out"; exit 1;; esac
  printf '#!/bin/sh
case "$*" in *"wait --for"*) exit 0;; *"get endpointslices"*) echo false;; *) exit 1;; esac
' > "$d/kubectl"
  if out=$(KYVERNO_WAIT_DEPLOYMENT_S=1 KYVERNO_WAIT_ENDPOINT_S=1 KYVERNO_WAIT_WEBHOOK_S=1 bash "$0" "$d/kubectl" 2>&1); then
    echo "self-test: an endpoint that is not ready was accepted"; exit 1
  fi
  case "$out" in *"no ready endpoint"*) echo "self-test ok (endpoint)";; *) echo "self-test: wrong message: $out"; exit 1;; esac
  printf '#!/bin/sh
case "$*" in *"wait --for"*) exit 0;; *"get endpointslices"*) echo true;; *) echo "connection refused"; exit 1;; esac
' > "$d/kubectl"
  if out=$(KYVERNO_WAIT_DEPLOYMENT_S=1 KYVERNO_WAIT_ENDPOINT_S=1 KYVERNO_WAIT_WEBHOOK_S=1 bash "$0" "$d/kubectl" 2>&1); then
    echo "self-test: a webhook that refuses was accepted"; exit 1
  fi
  case "$out" in *"webhook did not answer"*) echo "self-test ok (webhook)";; *) echo "self-test: wrong message: $out"; exit 1;; esac
  exit 0
fi

[ "$#" -ge 1 ] || { echo "usage: $0 <kubectl command and flags...> | --self-test" >&2; exit 2; }
KUBECTL=("$@")
dep_s="${KYVERNO_WAIT_DEPLOYMENT_S:-180}"; ep_s="${KYVERNO_WAIT_ENDPOINT_S:-120}"; wh_s="${KYVERNO_WAIT_WEBHOOK_S:-240}"

"${KUBECTL[@]}" -n kyverno wait --for=condition=Available deployment/kyverno-admission-controller --timeout="${dep_s}s" >/dev/null 2>&1 \
  || { echo "FAIL kyverno: the admission controller is not Available within ${dep_s}s"; exit 1; }
echo "PASS kyverno: the admission controller is Available"

end=$((SECONDS + ep_s))
until "${KUBECTL[@]}" -n kyverno get endpointslices -l kubernetes.io/service-name=kyverno-svc \
        -o jsonpath='{.items[*].endpoints[*].conditions.ready}' 2>/dev/null | grep -q true; do
  [ "$SECONDS" -lt "$end" ] || { echo "FAIL kyverno: kyverno-svc has no ready endpoint within ${ep_s}s"; exit 1; }
  sleep 2
done
echo "PASS kyverno: kyverno-svc has a ready endpoint"

# The webhook itself: a server-side dry run of a valid policy goes through validate-policy.kyverno.svc. Not applied, nothing is left.
probe() {
  "${KUBECTL[@]}" apply --dry-run=server -f - 2>&1 <<'YAML'
apiVersion: policies.kyverno.io/v1
kind: ValidatingPolicy
metadata: {name: readiness-probe}
spec:
  validationActions: [Audit]
  matchConstraints: {resourceRules: [{apiGroups: [""], apiVersions: [v1], operations: [CREATE], resources: [configmaps]}]}
  validations: [{expression: "true", message: "probe"}]
YAML
}
end=$((SECONDS + wh_s)); n=0
until out=$(probe); do
  n=$((n + 1))
  [ "$SECONDS" -lt "$end" ] || { echo "FAIL kyverno: the policy-validation webhook did not answer within ${wh_s}s: $(head -c 300 <<<"$out")"; exit 1; }
  sleep 2
done
echo "PASS kyverno: the policy-validation webhook answers (after $n refused probes)"
