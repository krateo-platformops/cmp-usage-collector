#!/usr/bin/env bash
# The kind proof of the host meter and the blueprint image index writer, on a disposable cluster.
#
# Host namespaces are simulated with labels (krateo.io/tenant-user) and pods that carry the
# syncer's managed-by label and run known public images; no vcluster is needed. The real index
# writer builds the index from sandbox run namespaces and a CompositionDefinition's
# status.chartImages, the real meter reads it and posts to a fake showback, and the posted records
# are asserted. Both binaries run on this machine as the chart's ServiceAccounts (kubeconfig
# impersonation), so the chart's RBAC is what is exercised, and it is read-only for the meter.
#
# The index guard (the platform's Kyverno policy on blueprint-images-*) is installed from the released
# blueprint-rollout chart (0.2.91), so the writer's index writes go through the real guard and its limits are asserted.
#
# No image is built or pushed. Run it inside ONE heavy.sh call:
#   ~/krateo/heavy.sh bash hack/kind/e2e-host-meter.sh
# The cluster lives and dies inside this script (trap), by its exact name; a cluster that already
# has that name is never touched.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-hostmeter-e2e}
WORK=${WORK:-$ROOT/hack/.work/host-meter}
KCFG="$WORK/kind.kubeconfig"
GUARD_CHART=oci://ghcr.io/krateo-blueprints/charts/blueprint-rollout
GUARD_VERSION=0.2.91 # image index guard with the approved.metering and index-follows-approval rules
KYVERNO_CHART=3.9.2
SB_ADDR=127.0.0.1:18081
INTERVAL=1m
CREATED=0
PIDS=()
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $*"; }
k() { kubectl --kubeconfig "$KCFG" "$@"; }

cleanup() {
  for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" >/dev/null 2>&1; done
  if [ "$CREATED" = 1 ] && [ "${KEEP:-0}" != 1 ]; then
    kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1
  fi
  rm -f "$KCFG" "$WORK"/as-*.kubeconfig
}
trap cleanup EXIT

step "0. preconditions: disk, no cluster of this name"
mkdir -p "$WORK"
FREE_G=$(df -k / | awk 'NR==2 {print int($4/1048576)}')
echo "free on / : ${FREE_G}G"; docker system df 2>&1 | sed 's/^/  /'
if [ "$FREE_G" -lt 10 ]; then echo "less than 10G free: not starting"; exit 3; fi
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then echo "cluster $CLUSTER already exists and is not ours: not touching it"; exit 3; fi

step "1. cluster, binaries"
# The kubelet's serving certificate must be verifiable against the cluster CA (the meter never skips
# verification): kind's kubelet serves a self-signed certificate by default, so it requests a
# certificate from the cluster CA instead (serverTLSBootstrap), and its CSR is approved below.
cat >"$WORK/kind-config.yaml" <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    kubeadmConfigPatches:
      - |
        kind: KubeletConfiguration
        serverTLSBootstrap: true
YAML
kind create cluster --name "$CLUSTER" --config "$WORK/kind-config.yaml" --kubeconfig "$KCFG" --wait 180s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
CREATED=1
k get nodes >/dev/null 2>&1 && pass "kind cluster $CLUSTER up" || { fail "cluster not reachable"; exit 1; }
(cd "$ROOT" && go build -o "$WORK/host-meter" ./cmd/host-meter && go build -o "$WORK/fake-showback" ./hack/fake-showback) \
  && pass "host-meter and fake-showback built" || { fail "go build"; exit 1; }
python3 -c "import yaml" 2>/dev/null || pip install --user -q pyyaml

step "2. the chart's RBAC, applied as rendered, and the identities the binaries run as"
CHART="$WORK/chart"; rm -rf "$CHART"; mkdir -p "$CHART"; cp -r "$ROOT/helm/cmp-usage-collector" "$CHART/"
sed -i.b 's/CHART_VERSION/0.0.0/g' "$CHART/cmp-usage-collector/Chart.yaml" "$CHART/cmp-usage-collector/values.yaml"
k create namespace krateo-system >/dev/null; k create namespace krateo-blueprint-records >/dev/null
helm template hm "$CHART/cmp-usage-collector" -n krateo-system --set showback.url=http://$SB_ADDR \
  --set health.clickhouse.existingSecret=x --set hostMeter.enabled=true --set hostMeter.indexWriter.enabled=true \
  --set hostMeter.indexWriter.platformSource.enabled=true --set hostMeter.indexWriter.platformSource.version=v1alpha1 \
  --set hostMeter.indexWriter.platformSource.namespace=krateo-system --set hostMeter.indexWriter.platformSource.name=platform-obj \
  --show-only templates/host-meter.yaml --show-only templates/index-writer.yaml >"$WORK/rendered.yaml"
python3 - "$WORK/rendered.yaml" >"$WORK/rbac.yaml" <<'PY'
import sys,re
keep={"ServiceAccount","ClusterRole","ClusterRoleBinding","Role","RoleBinding"}
for d in re.split(r"\n---\n", open(sys.argv[1]).read()):
    m=re.search(r"^kind: (\w+)$", d, re.M)
    if m and m.group(1) in keep:
        print("---"); print(d)
PY
k apply -f "$WORK/rbac.yaml" >/dev/null && pass "ServiceAccounts, ClusterRoles and Roles of both Deployments applied" || fail "apply rbac"
# impersonating kubeconfigs: the binaries then run with exactly the rendered grants.
mkas() { python3 - "$KCFG" "$1" "$2" <<'PY'
import json,subprocess,sys
cfg=json.loads(subprocess.check_output(["kubectl","--kubeconfig",sys.argv[1],"config","view","--raw","-o","json"]))
for u in cfg["users"]: u["user"]["as"]=sys.argv[2]
json.dump(cfg,open(sys.argv[3],"w"))
PY
}
METER_SA=system:serviceaccount:krateo-system:hm-cmp-usage-collector-host-meter
WRITER_SA=system:serviceaccount:krateo-system:cmp-usage-collector-index-writer
mkas $WRITER_SA "$WORK/as-writer.kubeconfig"
# The meter reads the kubelet directly, and the kubelet ignores impersonation headers, so the meter
# runs with a real ServiceAccount token of the rendered ServiceAccount, minted on demand by an
# exec credential plugin (the token is never written to a file).
cat >"$WORK/meter-token.sh" <<SH
#!/usr/bin/env bash
t=\$(kubectl --kubeconfig "$KCFG" -n krateo-system create token hm-cmp-usage-collector-host-meter --duration 1h)
printf '{"apiVersion":"client.authentication.k8s.io/v1","kind":"ExecCredential","status":{"token":"%s"}}' "\$t"
SH
chmod +x "$WORK/meter-token.sh"
python3 - "$KCFG" "$WORK/meter-token.sh" "$WORK/as-meter.kubeconfig" <<'PY'
import json,subprocess,sys
cfg=json.loads(subprocess.check_output(["kubectl","--kubeconfig",sys.argv[1],"config","view","--raw","-o","json"]))
for u in cfg["users"]:
    u["user"]={"exec":{"apiVersion":"client.authentication.k8s.io/v1","command":sys.argv[2],"interactiveMode":"Never"}}
json.dump(cfg,open(sys.argv[3],"w"))
PY
can() { k auth can-i "$@" >/dev/null 2>&1; }
ok=1
for spec in "list pods --all-namespaces" "list namespaces" "list persistentvolumeclaims --all-namespaces" "list configmaps -n krateo-blueprint-records"; do
  can $spec --as=$METER_SA || { echo "  meter cannot: $spec"; ok=0; }
done
can get nodes/stats --as=$METER_SA && can list nodes --as=$METER_SA || { echo "  meter cannot read nodes or nodes/stats"; ok=0; }
can get configmaps/blueprint-rollout -n krateo-system --as=$METER_SA || { echo "  meter cannot read the rollout record"; ok=0; }
[ $ok = 1 ] && pass "meter can read pods, namespaces, PVCs, the kubelet stats, the index and the rollout record" || fail "meter read grants"
# A SubjectAccessReview evaluated AS the meter ServiceAccount (user and the groups the apiserver
# gives every ServiceAccount): prints "<allowed>|<reason>". The reason names the granting binding.
NS_OF_METER=krateo-system
sar() { # verb resource [subresource] [namespace]
  cat <<YAML | k create -f - -o jsonpath='{.status.allowed}|{.status.reason}' 2>&1
apiVersion: authorization.k8s.io/v1
kind: SubjectAccessReview
spec:
  user: $METER_SA
  groups: [system:serviceaccounts, system:serviceaccounts:$NS_OF_METER, system:authenticated]
  resourceAttributes: {verb: $1, resource: $2, subresource: "${3:-}", namespace: "${4:-}"}
YAML
}
case "$METER_SA" in system:serviceaccount:krateo-system:?*) ;; *) fail "METER_SA is not a ServiceAccount username: '$METER_SA'"; exit 1;; esac
# planted controls: the probe must see the chart's grant and a denial, else the instrument is wrong
c1=$(sar get nodes stats); c2=$(sar delete nodes "")
case "$c1" in "true|"*hm-cmp-usage-collector-host-meter*) pass "probe control: get nodes/stats ALLOWED, ${c1#true|}";; *) fail "probe control get nodes/stats: '$c1'";; esac
case "$c2" in "false|"*|"|"*) pass "probe control: delete nodes DENIED ('${c2#*|}')";; *) fail "probe control delete nodes: '$c2'";; esac
np=1
for spec in "get nodes proxy" "create nodes proxy" "update nodes proxy" "patch nodes proxy" "create pods exec default" "create pods attach default" "create pods portforward default"; do
  set -- $spec; r=$(sar "$1" "$2" "$3" "${4:-}")
  case "$r" in false\|*|\|*) ;; *) echo "  meter NOT denied: $spec -> '$r'"; np=0;; esac
done
[ $np = 1 ] && pass "meter is denied nodes/proxy (its GET reaches the kubelet's exec), pods/exec, pods/attach, pods/portforward" || fail "meter can reach the node proxy or exec"
! can get configmaps -n krateo-system --as=$METER_SA && pass "meter reads the rollout record by name only" || fail "meter reads every ConfigMap in krateo-system"
{ ! can create configmaps -n krateo-blueprint-records --as=$METER_SA && ! can update configmaps -n krateo-blueprint-records --as=$METER_SA \
  && ! can get secrets --all-namespaces --as=$METER_SA && ! can delete pods -n default --as=$METER_SA && ! can get configmaps -n kube-system --as=$METER_SA; } \
  && pass "meter cannot write the index, read Secrets, delete, or read ConfigMaps elsewhere" || fail "meter is over-privileged"
can create configmaps -n krateo-blueprint-records --as=$WRITER_SA && can update configmaps -n krateo-blueprint-records --as=$WRITER_SA \
  && ! can delete configmaps -n krateo-blueprint-records --as=$WRITER_SA && ! can create configmaps -n kube-system --as=$WRITER_SA && ! can get secrets --all-namespaces --as=$WRITER_SA \
  && pass "writer writes the index namespace only, never deletes, reads no Secret" || fail "writer grants"

step "2a. the kubelet, read directly, with its serving certificate verified"
NODE_IP=$(k get node -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
python3 - "$KCFG" >"$WORK/ca.crt" <<'PY'
import json,subprocess,sys,base64
cfg=json.loads(subprocess.check_output(["kubectl","--kubeconfig",sys.argv[1],"config","view","--raw","-o","json"]))
print(base64.b64decode(cfg["clusters"][0]["cluster"]["certificate-authority-data"]).decode())
PY
for i in $(seq 40); do
  pend=$(k get csr -o jsonpath='{range .items[?(@.spec.signerName=="kubernetes.io/kubelet-serving")]}{.metadata.name}{"\n"}{end}' 2>/dev/null)
  [ -n "$pend" ] && echo "$pend" | xargs -r kubectl --kubeconfig "$KCFG" certificate approve >/dev/null 2>&1
  code=$(curl -s -o /dev/null -w '%{http_code}' --cacert "$WORK/ca.crt" -H "Authorization: Bearer $(k -n krateo-system create token hm-cmp-usage-collector-host-meter --duration 10m)" "https://$NODE_IP:10250/stats/summary" 2>/dev/null)
  [ "$code" = 200 ] && break; sleep 3
done
[ "$code" = 200 ] && pass "meter ServiceAccount reads https://<InternalIP>:10250/stats/summary, certificate verified against the cluster CA (HTTP $code)" \
  || fail "kubelet read with the cluster CA: HTTP $code (cert verification or nodes/stats grant): $(curl -sS -o /dev/null --cacert "$WORK/ca.crt" "https://$NODE_IP:10250/stats/summary" 2>&1 | head -3)"
code=$(curl -s -o /dev/null -w '%{http_code}' --cacert "$WORK/ca.crt" -H "Authorization: Bearer $(k -n krateo-system create token cmp-usage-collector-index-writer --duration 10m)" "https://$NODE_IP:10250/stats/summary" 2>/dev/null)
[ "$code" = 403 ] && pass "a ServiceAccount without nodes/stats is refused by the kubelet (HTTP 403)" || fail "writer ServiceAccount on the kubelet: HTTP $code"

step "2b. the collector's Service selects the collector pods only"
helm template hm "$CHART/cmp-usage-collector" -n krateo-system --set showback.url=http://$SB_ADDR \
  --set health.clickhouse.existingSecret=x --set hostMeter.enabled=true --set hostMeter.indexWriter.enabled=true >"$WORK/full.yaml"
# stand-ins: one pause pod per rendered Deployment, carrying exactly that Deployment's pod-template labels
python3 - "$WORK/full.yaml" >"$WORK/svcpods.yaml" <<'PY'
import sys,yaml,json
for d in yaml.safe_load_all(open(sys.argv[1])):
    if not d: continue
    if d["kind"]=="Deployment":
        pod={"apiVersion":"v1","kind":"Pod","metadata":{"name":d["metadata"]["name"]+"-pod","namespace":"krateo-system","labels":d["spec"]["template"]["metadata"]["labels"]},
             "spec":{"containers":[{"name":"c","image":"registry.k8s.io/pause:3.10","ports":[{"name":"metrics","containerPort":8080}]}]}}
        print(json.dumps(pod))
    elif d["kind"]=="Service":
        print(json.dumps(d))
PY
python3 - "$WORK/full.yaml" <<'PY' && pass "the three Deployment selectors are pairwise disjoint and each matches only its own pod template" || fail "Deployment selectors overlap"
import sys,yaml
ds={d["metadata"]["name"]:d for d in yaml.safe_load_all(open(sys.argv[1])) if d and d["kind"]=="Deployment"}
assert len(ds)==3, list(ds)
sel={n:d["spec"]["selector"]["matchLabels"] for n,d in ds.items()}
lab={n:d["spec"]["template"]["metadata"]["labels"] for n,d in ds.items()}
match=lambda s,l: all(l.get(k)==v for k,v in s.items())
bad=[(a,b) for a in ds for b in ds if (a==b)!=match(sel[a],lab[b])]
comp={n:s.get("app.kubernetes.io/component") for n,s in sel.items()}
if bad or sorted(comp.values())!=["collector","host-meter","index-writer"]:
    print("overlap/mismatch:",bad,comp); sys.exit(1)
PY
k apply -f "$WORK/svcpods.yaml" >/dev/null
for p in $(k -n krateo-system get pods -o name); do k -n krateo-system wait --for=condition=Ready $p --timeout=120s >/dev/null 2>&1; done
SVC=hm-cmp-usage-collector
for i in $(seq 30); do
  TARGETS=$(k -n krateo-system get endpointslices -l kubernetes.io/service-name=$SVC -o json | python3 -c 'import json,sys; print(" ".join(sorted(e["targetRef"]["name"] for s in json.load(sys.stdin)["items"] for e in s.get("endpoints",[]))))')
  [ -n "$TARGETS" ] && break; sleep 2
done
[ "$TARGETS" = "hm-cmp-usage-collector-pod" ] && pass "Service endpoints are the collector pod only: $TARGETS" || fail "Service endpoints: '$TARGETS' (the meter or writer is selected)"
k -n krateo-system delete pod --all --wait=false >/dev/null 2>&1

step "3. workloads: sandbox runs (known images), records, a CompositionDefinition, tenant pods"
pod() { # ns name image synced(1|0) cpu mem [cmd...]  (a pod that runs the image)
  local ns=$1 name=$2 img=$3 synced=$4 cpu=$5 mem=$6; shift 6
  local cmd=""; [ $# -gt 0 ] && cmd="command: [\"sh\",\"-c\",\"$*\"]"
  local lbl=""; [ "$synced" = 1 ] && lbl="vcluster.loft.sh/managed-by: vc"
  cat <<YAML | k apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata: {name: $name, namespace: $ns, labels: {$lbl}, annotations: {}}
spec:
  terminationGracePeriodSeconds: 0
  containers:
    - name: c
      image: $img
      $cmd
      resources: {requests: {cpu: $cpu, memory: $mem}}
YAML
}
SLEEP='sleep 100000'
BURN='while :; do :; done'
# all from registry.k8s.io (no Docker Hub rate limit); pause images and nginx run without a command
IMG_X=registry.k8s.io/pause:3.10; IMG_Y=registry.k8s.io/e2e-test-images/busybox:1.29-4; IMG_OS=registry.k8s.io/e2e-test-images/nginx:1.14-4
IMG_PLAT=registry.k8s.io/e2e-test-images/busybox:1.36.1-1; IMG_U=registry.k8s.io/pause:3.9
sandbox() { # run blueprint image [command...]
  local run=$1 bp=$2 img=$3; shift 3
  k create namespace "bp-sbx-$run" >/dev/null; k label namespace "bp-sbx-$run" krateo.io/sandbox-run-id="$run" >/dev/null
  k annotate namespace "bp-sbx-$run" krateo.io/blueprint="$bp" >/dev/null
  pod "bp-sbx-$run" probe "$img" 0 10m 8Mi "$@"
}
APPROVED=sha256:$(printf 'a%.0s' $(seq 64)); OTHER=sha256:$(printf 'b%.0s' $(seq 64))
record() { k -n krateo-blueprint-records create configmap "blueprint-record-$1" --from-literal=approved.digest=$APPROVED --from-literal=chart.digest=$APPROVED ${2:+--from-literal=approved.metering=$2} ${3:+--from-literal=chart.metering=$3} >/dev/null; }
# The platform entry: no record, no sandbox. The writer's platform source reads krateo-system/platform-obj
# (a fake object with a status.platformImages field) and writes blueprint-images-platform.
# The released guard below (0.2.91) has no rule for that entry (it still requires an approved record
# for every key), so this one pass runs BEFORE the guard is installed, with nothing else to index yet:
# the platform entry is then in place when the guard arrives, and the writer started in step 4 (same
# platform source on) finds it complete and writes nothing to it.
k create namespace krateo-platform-probe >/dev/null
pod krateo-platform-probe platprobe "$IMG_PLAT" 0 10m 8Mi "$SLEEP"
k -n krateo-platform-probe wait --for=condition=Ready pod/platprobe --timeout=120s >/dev/null 2>&1 || fail "platform probe pod not Ready"
digest_of() { k -n "$1" get pod "$2" -o jsonpath='{.status.containerStatuses[0].imageID}' | sed 's/.*@//'; }
D_PLAT=$(digest_of krateo-platform-probe platprobe)
cat <<YAML | k apply -f - >/dev/null
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: installers.composition.krateo.io}
spec:
  group: composition.krateo.io
  scope: Namespaced
  names: {kind: Installer, listKind: InstallerList, plural: installers, singular: installer}
  versions:
    - name: v1alpha1
      served: true
      storage: true
      schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}
      subresources: {status: {}}
YAML
k wait --for=condition=Established crd/installers.composition.krateo.io --timeout=60s >/dev/null
cat <<YAML | k apply -f - >/dev/null
apiVersion: composition.krateo.io/v1alpha1
kind: Installer
metadata: {name: platform-obj, namespace: krateo-system}
YAML
k -n krateo-system patch installers.composition.krateo.io platform-obj --subresource=status --type merge \
  -p "{\"status\":{\"platformImages\":{\"digests\":[\"$D_PLAT\",\"sha256:notadigest\"],\"pods\":1,\"missingImageID\":0}}}" >/dev/null
PSFLAGS="--platform-source --platform-source-version v1alpha1 --platform-source-namespace krateo-system --platform-source-name platform-obj"
KUBECONFIG="$WORK/as-writer.kubeconfig" "$WORK/host-meter" index-writer --writer-interval 3s --metrics-addr 127.0.0.1:18083 $PSFLAGS >"$WORK/writer-platform.log" 2>&1 &
PWPID=$!; PIDS+=("$PWPID")
for i in $(seq 40); do k -n krateo-blueprint-records get cm blueprint-images-platform >/dev/null 2>&1 && break; sleep 2; done
kill "$PWPID" >/dev/null 2>&1; wait "$PWPID" 2>/dev/null
KEYP="sha256-$(printf '%s' "$D_PLAT" | python3 -c 'import hashlib,sys; print(hashlib.sha256(sys.stdin.read().encode()).hexdigest())')"   # the digest set's own digest
pidx() { k -n krateo-blueprint-records get cm blueprint-images-platform -o json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get("data",{}).get(sys.argv[1],""))' "$1"; }
[ "$(pidx "$KEYP")" = "$D_PLAT" ] && pass "platform entry: keyed by the digest set, holds only the valid digest (the malformed one is dropped), no record needed" || fail "platform entry: '$(pidx "$KEYP")' (want $D_PLAT)"
[ "$(pidx metering)" = host ] && pass "platform entry metering is host" || fail "platform metering '$(pidx metering)'"
k -n krateo-blueprint-records get cm blueprint-record-platform >/dev/null 2>&1 && fail "a platform record exists" || pass "no platform record was created or needed"
sandbox r1 bpx "$IMG_X"; sandbox r2 bpy "$IMG_Y" "$SLEEP"; sandbox r3 openstack "$IMG_OS"
record bpx; record bpy; record openstack adapter
# bpx: a pending submission says adapter (chart.metering) but only approved.metering counts
k -n krateo-blueprint-records patch configmap blueprint-record-bpx --type merge -p '{"data":{"chart.metering":"adapter"}}' >/dev/null
# the platform's blueprint rollout record: bpx for everyone, bpy only for alice; openstack for everyone (adapter-metered)
k -n krateo-system create configmap blueprint-rollout --from-literal=bpx.stage=all --from-literal=bpy.stage=selected \
  --from-literal=bpy.tenants=alice --from-literal=openstack.stage=all >/dev/null
# a sandbox of an unapproved blueprint (no record): never indexed
sandbox r5 ghost "$IMG_U"
# a CompositionDefinition publishing chart images: bpx's approved chart lists nothing new; a chart
# that is NOT the approved one (OTHER) lists the unattributed image and must not be indexed.
cat <<YAML | k apply -f - >/dev/null
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: compositiondefinitions.core.krateo.io}
spec:
  group: core.krateo.io
  scope: Namespaced
  names: {kind: CompositionDefinition, listKind: CompositionDefinitionList, plural: compositiondefinitions, singular: compositiondefinition}
  versions:
    - name: v1alpha1
      served: true
      storage: true
      schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}
YAML
k wait --for=condition=Established crd/compositiondefinitions.core.krateo.io --timeout=60s >/dev/null
for r in r1 r2 r3 r5; do k -n bp-sbx-$r wait --for=condition=Ready pod/probe --timeout=120s >/dev/null 2>&1 || fail "sandbox $r not Ready"; done
digest_of() { k -n "$1" get pod "$2" -o jsonpath='{.status.containerStatuses[0].imageID}' | sed 's/.*@//'; }
D_U=$(digest_of bp-sbx-r5 probe); D_X=$(digest_of bp-sbx-r1 probe); D_Y=$(digest_of bp-sbx-r2 probe)
echo "  imageID digests: X=${D_X:0:19} Y=${D_Y:0:19} unattributed=${D_U:0:19}"
case "$D_X$D_Y$D_U" in *sha256:*) pass "kubelet reports imageIDs with digests";; *) fail "no digest in imageID: $(k -n bp-sbx-r1 get pod probe -o jsonpath='{.status.containerStatuses[0].imageID}')";; esac
cat <<YAML | k apply -f - >/dev/null
apiVersion: core.krateo.io/v1alpha1
kind: CompositionDefinition
metadata: {name: bpy, namespace: default}
status:
  chartImages:
    chartDigest: $APPROVED
    renderedWith: defaults
    images:
      - {ref: "docker.io/library/busybox@$D_Y", digest: "$D_Y"}
      - {ref: "docker.io/library/tagonly:1"}
YAML
cat <<YAML | k apply -f - >/dev/null
apiVersion: core.krateo.io/v1alpha1
kind: CompositionDefinition
metadata: {name: bpx, namespace: default}
status:
  chartImages:
    chartDigest: $OTHER
    renderedWith: defaults
    images:
      - {ref: "registry.k8s.io/pause@$D_U", digest: "$D_U"}
YAML
# bpy also has a chart rendered with a chart-shipped render values file (admitted) and one with a
# renderedWith the writer does not know (skipped); the digests are made up, no pod runs them
D_RV=sha256:$(printf 'c%.0s' $(seq 64)); D_UNK=sha256:$(printf 'd%.0s' $(seq 64))
for cd in "bpy-rv:defaults+render-values:$D_RV" "bpy-unk:defaults+future-value:$D_UNK"; do
IFS=: read -r cdname rw dg <<<"$cd"
cat <<YAML | k apply -f - >/dev/null
apiVersion: core.krateo.io/v1alpha1
kind: CompositionDefinition
metadata: {name: $cdname, namespace: default, labels: {krateo.io/blueprint: bpy}}
status:
  chartImages:
    chartDigest: $APPROVED
    renderedWith: "$rw"
    images:
      - {ref: "example.invalid/app@$dg", digest: "$dg"}
YAML
done
# the status stanza is only kept if the CRD has no status subresource (it has none here)
k get compositiondefinitions.core.krateo.io bpy -o jsonpath='{.status.chartImages.chartDigest}' | grep -q sha256 && pass "CompositionDefinition status.chartImages stored" || fail "CD status"

step "3b. the index guard (Kyverno + the released blueprint-rollout chart $GUARD_VERSION)"
helm --kubeconfig "$KCFG" install kyverno kyverno --repo https://kyverno.github.io/kyverno --version $KYVERNO_CHART -n kyverno --create-namespace \
  --wait --timeout 8m --set cleanupController.enabled=false --set reportsController.enabled=false --set admissionController.replicas=1 >/dev/null 2>&1 \
  && pass "Kyverno $KYVERNO_CHART up" || { fail "kyverno install"; exit 1; }
k label namespace krateo-blueprint-records app.kubernetes.io/part-of=krateo-blueprint-rollout --overwrite >/dev/null
helm --kubeconfig "$KCFG" install blueprint-rollout "$GUARD_CHART" --version "$GUARD_VERSION" --set createRecordNamespace=false \
  --set "imageIndex.writers={${WRITER_SA}}" >/dev/null 2>&1 && pass "blueprint-rollout guard installed (writer: $WRITER_SA)" || { fail "guard install"; exit 1; }
k wait --for=jsonpath='{.status.conditionStatus.ready}'=true validatingpolicy/krateo-blueprint-image-index --timeout=180s >/dev/null 2>&1 || fail "image index policy not ready"
for i in $(seq 60); do
  out=$(k -n krateo-blueprint-records create configmap blueprint-images-probe --from-literal=metering=host 2>&1 || true)
  case "$out" in *"only the blueprint image index writer"*) break;; esac; sleep 2
done
case "$out" in *"only the blueprint image index writer"*) pass "the guard is serving refusals";; *) fail "guard never became active: $out";; esac

step "4. the index writer builds the index (as its ServiceAccount, through the guard)"
PLAT_RV=$(k -n krateo-blueprint-records get cm blueprint-images-platform -o jsonpath='{.metadata.resourceVersion}')
KUBECONFIG="$WORK/as-writer.kubeconfig" "$WORK/host-meter" index-writer --writer-interval 5s --metrics-addr 127.0.0.1:18082 $PSFLAGS >"$WORK/writer.log" 2>&1 &
WPID=$!; PIDS+=("$WPID")
for i in $(seq 40); do
  [ "$(k -n krateo-blueprint-records get cm -l krateo.io/blueprint-images=true -o name 2>/dev/null | wc -l)" -ge 4 ] && break; sleep 3
done
idx() { k -n krateo-blueprint-records get cm "blueprint-images-$1" -o json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin).get("data",{}).get(sys.argv[1],""))' "$2"; }
KEYX="sha256-$(printf 'a%.0s' $(seq 64))"
echo "$(idx bpx "$KEYX")" | grep -q "$D_X" && pass "bpx entry holds the sandbox-observed digest, keyed by the approved chart digest" || fail "bpx entry: $(k -n krateo-blueprint-records get cm blueprint-images-bpx -o yaml 2>&1 | head -20)"
idx bpx "$KEYX" | grep -q "$D_U" && fail "an image of a NON-approved chart was indexed for bpx" || pass "chartImages of a non-approved chart digest were refused"
echo "$(idx bpy "$KEYX")" | grep -q "$D_Y" && pass "bpy entry holds the digest (sandbox and chartImages agree, one line)" || fail "bpy entry"
[ "$(idx bpy "$KEYX" | tr , '\n' | grep -c "$D_Y")" = 1 ] && pass "union, deduplicated" || fail "bpy digest duplicated"
idx bpy "$KEYX" | grep -q "$D_RV" && pass "renderedWith defaults+render-values is attributed" || fail "defaults+render-values chartImages not indexed for bpy"
idx bpy "$KEYX" | grep -q "$D_UNK" && fail "an unknown renderedWith was indexed for bpy" || pass "an unknown renderedWith is skipped"
[ "$(k -n krateo-blueprint-records get cm blueprint-images-platform -o jsonpath='{.metadata.resourceVersion}')" = "$PLAT_RV" ] && pass "the step-4 writer left the complete platform entry untouched" || fail "the platform entry changed after the first pass"
[ "$(idx openstack metering)" = adapter ] && [ "$(idx bpx metering)" = host ] && pass "metering modes come from approved.metering: openstack=adapter, bpx=host (its pending chart.metering=adapter ignored)" || fail "metering modes"
k -n krateo-blueprint-records get cm blueprint-images-ghost >/dev/null 2>&1 && fail "an entry exists for a blueprint with no record" || pass "no record, no entry (ghost sandbox ignored)"
k -n krateo-blueprint-records get cm blueprint-images-bpx -o jsonpath='{.metadata.labels}' | grep -q 'krateo.io/blueprint-images' && pass "index labels set" || fail "index labels"
# append-only: delete the sandbox run of bpx; the entry keeps the digest after the next passes
k delete namespace bp-sbx-r1 --wait=true >/dev/null 2>&1; sleep 12
echo "$(idx bpx "$KEYX")" | grep -q "$D_X" && pass "append-only: the digest outlives its sandbox run" || fail "digest dropped after the sandbox ended"

F="the image index writer can change image indexes only"
out=$(k --as=$WRITER_SA -n krateo-blueprint-records patch configmap blueprint-record-bpx --type merge -p '{"data":{"note":"x"}}' 2>&1); rc=$?
{ [ $rc -ne 0 ] && case "$out" in *"$F"*) true;; *) false;; esac; } && pass "guard: the writer cannot patch a blueprint record" || fail "writer patched a record or was refused for another reason (rc=$rc): $out"
out=$(k -n krateo-blueprint-records patch configmap blueprint-images-bpx --type merge -p '{"data":{"metering":"adapter"}}' 2>&1); rc=$?
{ [ $rc -ne 0 ] && case "$out" in *"only the blueprint image index writer"*) true;; *) false;; esac; } && pass "guard: cluster-admin cannot edit an index" || fail "cluster-admin edited an index (rc=$rc): $out"

step "5. tenant namespaces and pods (every blueprint-shaped label on them lies)"
ns() { k create namespace "$1" >/dev/null; [ -n "${2:-}" ] && k label namespace "$1" krateo.io/tenant-user="$2" >/dev/null; }
ns hm-alice alice; ns hm-bob bob; ns hm-plain
pod hm-alice ay "$IMG_Y" 1 10m 16Mi "$BURN"
pod hm-alice au "$IMG_U" 1 20m 16Mi
pod hm-alice ap "$IMG_X" 0 50m 16Mi        # not synced: the child's host-side control plane
pod hm-alice apl "$IMG_PLAT" 1 50m 16Mi "$SLEEP"     # synced, digest in the platform entry
pod hm-alice aos "$IMG_OS" 1 500m 128Mi     # adapter-metered blueprint: skipped
pod hm-bob bx "$IMG_X" 1 200m 32Mi
pod hm-bob by "$IMG_Y" 1 100m 16Mi "$SLEEP"          # a blueprint bob is NOT granted (bpy is selected for alice only)
pod hm-plain px "$IMG_X" 1 1 1Gi            # namespace without the tenant label: out of scope
cat <<YAML | k apply -f - >/dev/null
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data, namespace: hm-alice}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
YAML
# the bpx pod mounts a claim; its labels and annotations claim bpy (they lie)
cat <<YAML | k apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: ax
  namespace: hm-alice
  labels: {vcluster.loft.sh/managed-by: vc, krateo.io/blueprint: bpy}
  annotations: {krateo.io/blueprint: bpy}
spec:
  terminationGracePeriodSeconds: 0
  containers:
    - name: c
      image: $IMG_X
      resources: {requests: {cpu: 100m, memory: 64Mi}}
      volumeMounts: [{name: d, mountPath: /data}]
  volumes: [{name: d, persistentVolumeClaim: {claimName: data}}]
YAML
for p in ax ay au ap apl aos; do k -n hm-alice wait --for=condition=Ready pod/$p --timeout=120s >/dev/null 2>&1 || fail "pod $p not Ready"; done
k -n hm-bob wait --for=condition=Ready pod/bx pod/by --timeout=120s >/dev/null 2>&1; k -n hm-plain wait --for=condition=Ready pod/px --timeout=120s >/dev/null 2>&1
pass "tenant pods running"
kill "$WPID" >/dev/null 2>&1

step "5b. sandbox runs as the platform stamps them: one whose chart digest is the approved digest, one whose is not"
# The same blueprint (bpx, approved.digest = $APPROVED), the same pod, the same requests; the only
# difference is the krateo.io/chart-digest annotation. Created after the index writer stopped, so the
# runs are not indexed. (Kyverno's sandbox policies are not installed here: the stamps are applied by hand.)
sbxrun() { # run digest
  cat <<YAML | k apply -f - >/dev/null
apiVersion: v1
kind: Namespace
metadata:
  name: bp-sbx-$1
  labels: {krateo.io/sandbox-run-id: $1, krateo.io/sandbox-blueprint: bpx}
  annotations: {krateo.io/blueprint: bpx, krateo.io/tenant-username: sandbox-test, krateo.io/chart-digest: "$2"}
YAML
  pod "bp-sbx-$1" probe "$IMG_X" 0 300m 16Mi
}
sbxrun m1 "$APPROVED"; sbxrun m2 "$OTHER"
for r in m1 m2; do k -n bp-sbx-$r wait --for=condition=Ready pod/probe --timeout=120s >/dev/null 2>&1 || fail "sandbox $r not Ready"; done
pass "sandbox runs bp-sbx-m1 (digest = approved.digest) and bp-sbx-m2 (another digest) running"

step "6. the meter (as its ServiceAccount, kubelet stats read directly) against a fake showback that refuses the first POST"
"$WORK/fake-showback" -addr $SB_ADDR -log "$WORK/showback.jsonl" -fail-first 1 >"$WORK/showback.log" 2>&1 &
PIDS+=("$!")
sleep 1
KUBECONFIG="$WORK/as-meter.kubeconfig" "$WORK/host-meter" meter --showback-url http://$SB_ADDR --showback-token-file "" --org e2e \
  --interval $INTERVAL --tick 10s --grace 10s --metrics-addr 127.0.0.1:18080 >"$WORK/meter.log" 2>&1 &
MPID=$!; PIDS+=("$MPID")
echo "  waiting for 4 windows (about 5 minutes)"
for i in $(seq 120); do
  n=$(python3 - "$WORK/showback.jsonl" <<'PY'
import json,sys
ws=set()
for l in open(sys.argv[1]):
    d=json.loads(l)
    if d["status"]==202:
        for r in d["records"]: ws.add(r["windowStart"])
print(len(ws))
PY
)
  [ "${n:-0}" -ge 4 ] && break; sleep 5
done
curl -s 127.0.0.1:18080/metrics >"$WORK/meter.metrics"
kill "$MPID" >/dev/null 2>&1

step "7. assertions on what was posted"
python3 - "$WORK/showback.jsonl" <<'PY' && pass "posted records match every assertion" || fail "posted-record assertions (see above)"
import json,sys,hashlib,collections
posts=[json.loads(l) for l in open(sys.argv[1])]
ok=[p for p in posts if p["status"]==202]; bad=[p for p in posts if p["status"]!=202]
errs=[]
def need(c,m):
    if not c: errs.append(m)
need(len(bad)>=1,"the fake showback never refused a POST (retry not exercised)")
recs=[r for p in ok for r in p["records"]]
need(len(recs)>0,"nothing accepted")
# retry: the refused batch is re-sent with the same record ids
badids={r["recordId"] for p in bad for r in p["records"]}
okids={r["recordId"] for r in recs}
need(badids and badids<=okids,"a refused batch was not re-sent with the same record ids")
def rid(src,org,tenant,bp,res,metric,ws):
    h=hashlib.sha256()
    for p in (src,org,tenant,bp,res,metric,ws): h.update(p.encode()); h.update(b"\0")
    return h.hexdigest()[:32]
for r in recs:
    need(r["recordId"]==rid(r.get("source") or "adapter",r["org"],r["tenant"],r["blueprint"],r["resourceId"],r["metric"],r["windowStart"]),"recordId is not showback's deterministicID: %s"%r)
    need(r.get("source")=="host-meter","source %s"%r.get("source"))
    need(r["org"]=="e2e","org")
    need(r["tenant"] in ("alice","bob","sandbox-test"),"tenant %s (out-of-scope namespace metered?)"%r["tenant"])
    need(r["blueprint"]!="openstack" and "openstack" not in r["resourceId"],"adapter-mode blueprint metered")
    need(r["blueprint"] in ("bpx","bpy","_unattributed","_platform"),"blueprint %s"%r["blueprint"])
    need(r["blueprint"] not in ("_unattributed","_platform") or r["metric"]!="blueprint.active","blueprint.active on a fallback bucket")
# dedupe by id (a re-post replaces); take the last windows
by={}
for r in recs: by[r["recordId"]]=r
rows=list(by.values())
wins=sorted({r["windowStart"] for r in rows})
need(len(wins)>=3,"fewer than 3 windows: %s"%wins)
# a full window in the middle (the first may be partial, the last may be incomplete)
def get(win,tenant,bp,metric):
    for r in rows:
        if r["windowStart"]==win and r["tenant"]==tenant and r["blueprint"]==bp and r["metric"]==metric: return r
w=wins[-2]
def q(tenant,bp,metric):
    r=get(w,tenant,bp,metric); need(r is not None,"missing %s/%s/%s in %s"%(tenant,bp,metric,w)); return r
def approx(r,want,what,tol=0.02):
    if r is not None: need(abs(r["quantity"]-want)<=max(tol*want,1e-6),"%s = %s, want %s"%(what,r["quantity"],want))
r=q("alice","bpx","compute.cpu");   approx(r,0.1,"alice bpx cpu (the labels claiming bpy are ignored)")
r=q("alice","bpx","compute.memory"); approx(r,64/1024,"alice bpx memory GiB")
r=q("alice","bpx","blueprint.active"); approx(r,1,"alice bpx active: 1 instance per window")
r=q("alice","bpx","storage.pvc");   approx(r,1.0,"alice bpx pvc GiB (the claim is mounted by the bpx pod)")
need(r is None or r["resourceId"].startswith("hm-alice/bpx/"),"pvc resource id %s"%(r and r["resourceId"]))
r=q("alice","_unattributed","compute.cpu"); approx(r,0.02,"alice unattributed cpu")
r=q("alice","_platform","compute.cpu"); approx(r,0.1,"alice platform cpu (control-plane pod + platform-digest pod)")
r=q("bob","bpx","compute.cpu"); approx(r,0.2,"bob bpx cpu")
# bob runs bpy's image without the grant: compute rate, no blueprint fee, no bpy rows at all
r=q("bob","_unattributed","compute.cpu"); approx(r,0.1,"bob runs bpy's image without a grant: _unattributed")
need(not [x for x in rows if x["tenant"]=="bob" and x["blueprint"]=="bpy"],"bob (no grant) billed as bpy")
need(get(w,"bob","bpx","blueprint.active") is not None and get(w,"bob","_unattributed","blueprint.active") is None,"blueprint.active on an ungranted tenant")
# the burner uses far more than it requests, in at least one window from the kubelet counter
burn=[get(x,"alice","bpy","compute.cpu") for x in wins]
burn=[b for b in burn if b]
need(any(b["quantity"]>0.05 and b["tags"].get("basis")=="usage" for b in burn),"no window billed the burner on usage: %s"%[(b["quantity"],b["tags"]) for b in burn])
need(all(r["tags"].get("index_version") for r in rows),"index_version tag missing")
# sandbox runs: the same pod, requests and blueprint label; only the chart digest differs. The planted
# control is the comparison: attribution that ignored the digest would give both runs the same record.
r=q("sandbox-test","bpx","compute.cpu")
approx(r,0.3,"sandbox run with the approved digest: attributed to bpx")
need(r is None or r["resourceId"]=="bp-sbx-m1/bpx","match resource id %s"%(r and r["resourceId"]))
r=q("sandbox-test","bpx","blueprint.active"); need(r is None or r["resourceId"]=="bp-sbx-m1/bpx","active only for the matching run")
m=get(w,"sandbox-test","_unattributed","compute.cpu")
need(m is not None,"sandbox run with another digest: no _unattributed record")
if m is not None:
    approx(m,0.3,"sandbox run with another digest: same quantity, billed as _unattributed")
    need(m["resourceId"]=="bp-sbx-m2/_unattributed","mismatch resource id %s"%m["resourceId"])
need(not [x for x in rows if x["resourceId"].startswith("bp-sbx-m2/") and x["blueprint"]!="_unattributed"],"the mismatching run reached a blueprint")
need(not [x for x in rows if x["resourceId"].startswith("bp-sbx-m2/") and x["metric"]=="blueprint.active"],"blueprint.active on a refused run")
need({(x["blueprint"]) for x in rows if x["tenant"]=="sandbox-test"}=={"bpx","_unattributed"},"sandbox-test blueprints: %s"%{x["blueprint"] for x in rows if x["tenant"]=="sandbox-test"})
need(not [x for x in rows if x["resourceId"].startswith("bp-sbx-r")],"a sandbox namespace without a tenant stamp was metered")
if errs:
    print("\n".join("  ASSERT: "+e for e in errs if e)); sys.exit(1)
print("  windows:",len(wins),"records:",len(rows),"retried ids:",len(badids))
PY
grep -q '^host_meter_skipped_containers_total{reason="adapter"} [1-9]' "$WORK/meter.metrics" && pass "adapter-mode containers counted as skipped" || fail "skipped counter"
grep -q '^host_meter_unattributed_containers_total{reason="not_indexed"} [1-9]' "$WORK/meter.metrics" && pass "unattributed containers counted" || fail "unattributed counter"
# refused once per namespace and reason, not once per tick (the meter ticked many times over 4+ windows)
grep -q '^host_meter_sandbox_refused_total{reason="mismatch"} 1$' "$WORK/meter.metrics" && pass "the mismatching run is counted once: host_meter_sandbox_refused_total{reason=mismatch} 1" || fail "sandbox refusal counter: $(grep sandbox_refused "$WORK/meter.metrics")"
[ "$(grep -c '^host_meter_sandbox_refused_total' "$WORK/meter.metrics")" = 1 ] && pass "the matching run is not counted as a refusal (no other reason series)" || fail "sandbox refusal series: $(grep sandbox_refused "$WORK/meter.metrics")"
[ "$(grep -c 'sandbox run namespace not attributed' "$WORK/meter.log")" = 1 ] && pass "refusal logged once for the namespace" || fail "refusal log lines: $(grep -c 'sandbox run namespace not attributed' "$WORK/meter.log")"
{ grep -iq 'secret' "$WORK/meter.log" "$WORK/writer.log"; } && fail "a log mentions secrets" || pass "no Secret access attempted"

step "result"
echo "PASS=$PASS FAIL=$FAIL"
[ "$FAIL" = 0 ]
