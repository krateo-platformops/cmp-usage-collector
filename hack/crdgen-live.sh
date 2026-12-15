#!/usr/bin/env bash
# The CRD core-provider generates from helm/cmp-usage-collector/values.schema.json, applied to a real kube-apiserver
# and fed CRs.
#
# Why. The chart is installed as a Krateo composition: core-provider compiles values.schema.json into the CRD that
# admits the composition's CRs. That generator keeps authored `x-kubernetes-validations` (CEL) and plain structural
# keywords, and drops what it cannot express as CEL (a nested `allOf`/`if`).
# helm still refuses such a CR, but only after admission, deep inside the composition's reconcile. Only the generated
# CRD shows what admission really enforces.
#
# What it does, on a disposable kind cluster that it creates and deletes itself (CI only; never run it on a laptop):
#   1. builds core-provider's own generator at the pinned tag and writes the CRD for the WORKING-TREE chart;
#   2. fails on any generator warning that reports a dropped constraint (ConstraintDropped, StructureLoosened,
#      AcceptanceNarrowed) that hack/crdgen/covered-warnings.txt does not list, and on a listed one no longer emitted;
#   3. applies the CRD and sends the CRs of hack/crdgen/cases.py: valid child reader network policy values are
#      ADMITTED, every enabled-without-child-API-endpoints case is REFUSED with the rule's own message;
#   3b. the CR the installer emits (collector off, host meter and child reader on, showback.url, nothing else) is
#      ADMITTED; all three enabled false is REFUSED, also with `collector` absent (rule on the root, has()-guarded);
#   4. planted controls, which must FAIL: the same schema without the CEL rule, without the root rule, and with the
#      root `required` restored (the minimal CR is then refused). The CRs that step 3 refused must now
#      be admitted (enabled without childAPI, an empty childAPI.to), or the job would pass with the rule doing nothing.
#
# THE GENERATOR. The CRD is made by the calls core-provider's CompositionDefinition reconcile makes
# (internal/controllers/compositiondefinitions/schemadefaults.go): chart.SpecSchema, then
# internal/tools/crd/generation.GenerateCRDWithWarnings (plumbing crdgen GenerateWithDiagnostics), then
# ApplyValuesDefaults. Those packages are internal/, so no other module can import them: hack/crdgen/main.go is copied
# into a checkout of core-provider at the pinned tag and built there.
#
# THE PIN. hack/crdgen/core-provider.version is the core-provider release whose generator runs; keep it at the version
# the platform runs. To bump: set the new version, run this, and read any new warning as a change in the generator.
#
# Env: KIND_NODE_IMAGE (default: the one the installed kind ships), CORE_PROVIDER_DIR (an existing checkout at the pinned tag).
# Needs kind, kubectl, go (the version in core-provider's go.mod), git, python3 with PyYAML. Prints no credentials.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HACK="$ROOT/hack/crdgen"
CHART="$ROOT/helm/cmp-usage-collector"
VERSION="$(grep -v '^[[:space:]]*#' "$HACK/core-provider.version" | head -1 | tr -d '[:space:]')"
NODE_IMAGE="${KIND_NODE_IMAGE:-}"
WORK="$(mktemp -d)"
CLUSTER="crdgen-$$"
export KUBECONFIG="$WORK/kubeconfig"
cleanup() { kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; }
trap cleanup EXIT
log() { printf '\n== %s\n' "$*"; }
die() { echo "FAIL  $*" >&2; exit 1; }

[ -n "$VERSION" ] || die "hack/crdgen/core-provider.version names no version"

log "building core-provider's generator at $VERSION"
CP="${CORE_PROVIDER_DIR:-$WORK/core-provider}"
if [ -z "${CORE_PROVIDER_DIR:-}" ]; then
  git clone -q --depth 1 --branch "$VERSION" https://github.com/krateo-platformops/core-provider.git "$CP"
fi
[ "$(git -C "$CP" describe --tags --exact-match 2>/dev/null)" = "$VERSION" ] || die "$CP is not at tag $VERSION"
MOD="$CP/go/core-provider"
mkdir -p "$MOD/hack/blueprintcrd"
cp "$HACK/main.go" "$MOD/hack/blueprintcrd/main.go"
(cd "$MOD" && go build -tags crdgen -o "$WORK/crdgen" ./hack/blueprintcrd)

# gen NAME SCHEMA: copy the chart (version stamped, as the release does), put SCHEMA in as its values.schema.json, run
# the generator. Writes $WORK/NAME/{crd.yaml,warnings.txt} and the stamped values.yaml.
gen() {
  local name="$1" schema="$2" d="$WORK/$1/chart"
  mkdir -p "$WORK/$name"
  cp -R "$CHART" "$d"
  rm -rf "$d/tests" "$d/templates"
  cp "$schema" "$d/values.schema.json"
  sed -i 's/CHART_VERSION/0.0.0/g' "$d/Chart.yaml" "$d/values.yaml"
  "$WORK/crdgen" "$d" "$WORK/$name/crd.yaml" "$WORK/$name/warnings.txt"
}

# warnings NAME: fail on a dropped-constraint warning that is not listed, and on a listed one that is gone.
warnings() {
  python3 -I - "$WORK/$1/warnings.txt" "$HACK/covered-warnings.txt" <<'P'
import sys
fatal = ("crdgen ConstraintDropped:", "crdgen StructureLoosened:", "crdgen AcceptanceNarrowed:", "values.yaml default refused:")
got = [l.rstrip("\n") for l in open(sys.argv[1]) if l.strip()]
ok = [l.rstrip("\n") for l in open(sys.argv[2]) if l.strip() and not l.startswith("#")]
bad = [l for l in got if l.startswith(fatal) and l not in ok]
gone = [l for l in ok if l not in got]
for l in got:
    print("  warning:", l)
for l in bad:
    print("FAIL  generator dropped a constraint and nothing covers it:", l)
for l in gone:
    print("FAIL  hack/crdgen/covered-warnings.txt lists a warning the generator no longer emits (remove it):", l)
sys.exit(1 if bad or gone else 0)
P
}

# admit NAME: apply the CRD and send every case. Prints FAIL lines; returns non-zero on any FAIL.
admit() {
  local name="$1" crd="$WORK/$1/crd.yaml" dir="$WORK/$1/cases" pass=0 fail=0 verdict file label message out crdname
  python3 -I "$HACK/cases.py" "$WORK/$name/chart/values.yaml" "$crd" "$dir"
  crdname="$(python3 -I -c 'import sys,yaml;print(yaml.safe_load(open(sys.argv[1]))["metadata"]["name"])' "$crd")"
  kubectl delete crd "$crdname" --ignore-not-found --wait=true >/dev/null
  kubectl apply -f "$crd" >/dev/null
  kubectl wait --for=condition=Established "crd/$crdname" --timeout=60s >/dev/null
  while IFS=$'\t' read -r verdict file label message; do
    if out="$(kubectl create --dry-run=server -f "$dir/$file" 2>&1)"; then
      if [ "$verdict" = accept ]; then pass=$((pass + 1)); else fail=$((fail + 1)); echo "FAIL  $label: ADMITTED, expected refusal"; fi
    elif [ "$verdict" = refuse ]; then
      if grep -qF -- "$message" <<<"$out"; then pass=$((pass + 1)); else fail=$((fail + 1)); echo "FAIL  $label: refused, but not with the rule's message"; echo "      $out"; fi
    else
      fail=$((fail + 1)); echo "FAIL  $label: refused, expected admission"; echo "      $out"
    fi
  done <"$dir/cases.tsv"
  echo "admission: passed $pass, failed $fail"
  [ "$fail" -eq 0 ]
}

SCHEMA="$CHART/values.schema.json"

log "the chart as it is: generate and read the warnings"
gen real "$SCHEMA"
warnings real || die "the generated CRD drops a constraint nothing else enforces"

log "kind cluster ${NODE_IMAGE:+($NODE_IMAGE)}"
kind create cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" ${NODE_IMAGE:+--image "$NODE_IMAGE"} --wait 180s >/dev/null

log "the chart as it is: apply the CRD and admit"
admit real || die "the API server's verdicts on the generated CRD are wrong"

log "planted control: no CEL rule on the network policy node (must FAIL)"
python3 -I - "$SCHEMA" "$WORK/planted.json" <<'P'
import json, sys
s = json.load(open(sys.argv[1]))
n = s["properties"]["childReader"]["properties"]["networkPolicy"]
assert n.get("x-kubernetes-validations"), "the network policy node no longer has the rule: update the plant"
del n["x-kubernetes-validations"]
json.dump(s, open(sys.argv[2], "w"))
P
gen planted "$WORK/planted.json"
if admit planted >"$WORK/planted.out" 2>&1; then
  cat "$WORK/planted.out"; die "planted control was NOT caught: the cases pass with the rule removed"
fi
sed 's/^/  /' "$WORK/planted.out"
for want in "enabled without childAPI: ADMITTED" "enabled, childAPI.to empty: ADMITTED"; do
  grep -qF "$want" "$WORK/planted.out" || die "planted control failed, but not on '$want'"
done
echo "planted control failed as it should"

log "planted control: no root CEL rule, so all three enabled false is admitted (must FAIL)"
python3 -I - "$SCHEMA" "$WORK/planted-root.json" <<'P'
import json, sys
s = json.load(open(sys.argv[1]))
assert s.get("x-kubernetes-validations"), "the root no longer has the rule: update the plant"
del s["x-kubernetes-validations"]
json.dump(s, open(sys.argv[2], "w"))
P
gen planted-root "$WORK/planted-root.json"
if admit planted-root >"$WORK/planted-root.out" 2>&1; then
  cat "$WORK/planted-root.out"; die "planted control was NOT caught: the cases pass with the root rule removed"
fi
sed 's/^/  /' "$WORK/planted-root.out"
for want in "all three enabled false: ADMITTED" "collector off, others absent: ADMITTED"; do
  grep -qF "$want" "$WORK/planted-root.out" || die "planted root control failed, but not on '$want'"
done
echo "planted root control failed as it should"

log "planted control: root required restored (the incident), so the minimal installer CR is refused (must FAIL)"
python3 -I - "$SCHEMA" "$WORK/planted-required.json" <<'P'
import json, sys
s = json.load(open(sys.argv[1]))
assert "required" not in s, "the root has a required list again: that is the incident this control plants"
s["required"] = ["image", "showback", "record", "collection", "collector"]
json.dump(s, open(sys.argv[2], "w"))
P
gen planted-required "$WORK/planted-required.json"
if admit planted-required >"$WORK/planted-required.out" 2>&1; then
  cat "$WORK/planted-required.out"; die "planted control was NOT caught: the minimal CR is admitted with root required"
fi
sed 's/^/  /' "$WORK/planted-required.out"
grep -qF "minimal installer CR (collector off, host meter and child reader on): refused, expected admission" "$WORK/planted-required.out" \
  || die "planted required control failed, but not on the minimal installer CR"
echo "planted required control failed as it should"

echo
echo "crdgen-live: OK (generator core-provider $VERSION)"
