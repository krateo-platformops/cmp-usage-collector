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
METRICS_SERVER_VERSION=3.13.0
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
kind create cluster --name "$CLUSTER" --kubeconfig "$KCFG" --wait 180s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
CREATED=1
k get nodes >/dev/null 2>&1 && pass "kind cluster $CLUSTER up" || { fail "cluster not reachable"; exit 1; }
(cd "$ROOT" && go build -o "$WORK/host-meter" ./cmd/host-meter && go build -o "$WORK/fake-showback" ./hack/fake-showback) \
  && pass "host-meter and fake-showback built" || { fail "go build"; exit 1; }
helm --kubeconfig "$KCFG" install metrics-server metrics-server --repo https://kubernetes-sigs.github.io/metrics-server/ \
  --version $METRICS_SERVER_VERSION -n kube-system --set 'args={--kubelet-insecure-tls}' --wait --timeout 5m >/dev/null 2>&1 \
  && k wait --for=condition=Available apiservice/v1beta1.metrics.k8s.io --timeout=180s >/dev/null 2>&1 \
  && pass "metrics-server up, metrics.k8s.io served" || fail "metrics-server"

step "2. the chart's RBAC, applied as rendered, and the identities the binaries run as"
CHART="$WORK/chart"; rm -rf "$CHART"; mkdir -p "$CHART"; cp -r "$ROOT/helm/cmp-usage-collector" "$CHART/"
sed -i.b 's/CHART_VERSION/0.0.0/g' "$CHART/cmp-usage-collector/Chart.yaml" "$CHART/cmp-usage-collector/values.yaml"
k create namespace krateo-system >/dev/null; k create namespace krateo-blueprint-records >/dev/null
helm template hm "$CHART/cmp-usage-collector" -n krateo-system --set showback.url=http://$SB_ADDR \
  --set health.clickhouse.existingSecret=x --set hostMeter.enabled=true --set hostMeter.indexWriter.enabled=true \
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
mkas $METER_SA "$WORK/as-meter.kubeconfig"; mkas $WRITER_SA "$WORK/as-writer.kubeconfig"
can() { k auth can-i "$@" >/dev/null 2>&1; }
ok=1
for spec in "list pods --all-namespaces" "list namespaces" "list persistentvolumeclaims --all-namespaces" "list configmaps -n krateo-blueprint-records"; do
  can $spec --as=$METER_SA || { echo "  meter cannot: $spec"; ok=0; }
done
k --as=$METER_SA get --raw /apis/metrics.k8s.io/v1beta1/namespaces/kube-system/pods >/dev/null 2>&1 || { echo "  meter cannot read metrics.k8s.io"; ok=0; }
[ $ok = 1 ] && pass "meter can read pods, namespaces, PVCs, metrics.k8s.io and the index" || fail "meter read grants"
{ ! can create configmaps -n krateo-blueprint-records --as=$METER_SA && ! can update configmaps -n krateo-blueprint-records --as=$METER_SA \
  && ! can get secrets --all-namespaces --as=$METER_SA && ! can delete pods -n default --as=$METER_SA && ! can get configmaps -n kube-system --as=$METER_SA; } \
  && pass "meter cannot write the index, read Secrets, delete, or read ConfigMaps elsewhere" || fail "meter is over-privileged"
can create configmaps -n krateo-blueprint-records --as=$WRITER_SA && can update configmaps -n krateo-blueprint-records --as=$WRITER_SA \
  && ! can delete configmaps -n krateo-blueprint-records --as=$WRITER_SA && ! can create configmaps -n kube-system --as=$WRITER_SA && ! can get secrets --all-namespaces --as=$WRITER_SA \
  && pass "writer writes the index namespace only, never deletes, reads no Secret" || fail "writer grants"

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
record() { k -n krateo-blueprint-records create configmap "blueprint-record-$1" --from-literal=approved.digest=$APPROVED ${2:+--from-literal=metering=$2} >/dev/null; }
sandbox r1 bpx "$IMG_X"; sandbox r2 bpy "$IMG_Y" "$SLEEP"; sandbox r3 openstack "$IMG_OS"; sandbox r4 platform "$IMG_PLAT" "$SLEEP"
record bpx; record bpy; record openstack adapter; record platform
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
for r in r1 r2 r3 r4 r5; do k -n bp-sbx-$r wait --for=condition=Ready pod/probe --timeout=120s >/dev/null 2>&1 || fail "sandbox $r not Ready"; done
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
# the status stanza is only kept if the CRD has no status subresource (it has none here)
k get compositiondefinitions.core.krateo.io bpy -o jsonpath='{.status.chartImages.chartDigest}' | grep -q sha256 && pass "CompositionDefinition status.chartImages stored" || fail "CD status"

step "4. the index writer builds the index (as its ServiceAccount)"
KUBECONFIG="$WORK/as-writer.kubeconfig" "$WORK/host-meter" index-writer --writer-interval 5s --metrics-addr 127.0.0.1:18082 >"$WORK/writer.log" 2>&1 &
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
[ "$(idx openstack metering)" = adapter ] && [ "$(idx bpx metering)" = host ] && pass "metering modes: openstack=adapter (from the record), bpx=host (default)" || fail "metering modes"
k -n krateo-blueprint-records get cm blueprint-images-ghost >/dev/null 2>&1 && fail "an entry exists for a blueprint with no record" || pass "no record, no entry (ghost sandbox ignored)"
k -n krateo-blueprint-records get cm blueprint-images-bpx -o jsonpath='{.metadata.labels}' | grep -q 'krateo.io/blueprint-images' && pass "index labels set" || fail "index labels"
# append-only: delete the sandbox run of bpx; the entry keeps the digest after the next passes
k delete namespace bp-sbx-r1 --wait=true >/dev/null 2>&1; sleep 12
echo "$(idx bpx "$KEYX")" | grep -q "$D_X" && pass "append-only: the digest outlives its sandbox run" || fail "digest dropped after the sandbox ended"

step "5. tenant namespaces and pods (every blueprint-shaped label on them lies)"
ns() { k create namespace "$1" >/dev/null; [ -n "${2:-}" ] && k label namespace "$1" krateo.io/tenant-user="$2" >/dev/null; }
ns hm-alice alice; ns hm-bob bob; ns hm-plain
pod hm-alice ay "$IMG_Y" 1 10m 16Mi "$BURN"
pod hm-alice au "$IMG_U" 1 20m 16Mi
pod hm-alice ap "$IMG_X" 0 50m 16Mi        # not synced: the child's host-side control plane
pod hm-alice apl "$IMG_PLAT" 1 50m 16Mi "$SLEEP"     # synced, digest in the platform entry
pod hm-alice aos "$IMG_OS" 1 500m 128Mi     # adapter-metered blueprint: skipped
pod hm-bob bx "$IMG_X" 1 200m 32Mi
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
k -n hm-bob wait --for=condition=Ready pod/bx --timeout=120s >/dev/null 2>&1; k -n hm-plain wait --for=condition=Ready pod/px --timeout=120s >/dev/null 2>&1
pass "tenant pods running"
kill "$WPID" >/dev/null 2>&1

step "6. the meter (as its ServiceAccount) against a fake showback that refuses the first POST"
"$WORK/fake-showback" -addr $SB_ADDR -log "$WORK/showback.jsonl" -fail-first 1 >"$WORK/showback.log" 2>&1 &
PIDS+=("$!")
sleep 1
KUBECONFIG="$WORK/as-meter.kubeconfig" "$WORK/host-meter" meter --showback-url http://$SB_ADDR --org e2e \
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
def rid(org,tenant,bp,res,metric,ws):
    h=hashlib.sha256()
    for p in (org,tenant,bp,res,metric,ws): h.update(p.encode()); h.update(b"\0")
    return h.hexdigest()[:32]
for r in recs:
    need(r["recordId"]==rid(r["org"],r["tenant"],r["blueprint"],r["resourceId"],r["metric"],r["windowStart"]),"recordId is not showback's deterministicID: %s"%r)
    need(r.get("source")=="host-meter","source %s"%r.get("source"))
    need(r["org"]=="e2e","org")
    need(r["tenant"] in ("alice","bob"),"tenant %s (out-of-scope namespace metered?)"%r["tenant"])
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
r=q("alice","bpx","blueprint.active"); approx(r,1/60,"alice bpx active hours (1m window)")
r=q("alice","bpx","storage.pvc");   approx(r,1.0,"alice bpx pvc GiB (the claim is mounted by the bpx pod)")
need(r is None or r["resourceId"].startswith("hm-alice/bpx/"),"pvc resource id %s"%(r and r["resourceId"]))
r=q("alice","_unattributed","compute.cpu"); approx(r,0.02,"alice unattributed cpu")
r=q("alice","_platform","compute.cpu"); approx(r,0.1,"alice platform cpu (control-plane pod + platform-digest pod)")
r=q("bob","bpx","compute.cpu"); approx(r,0.2,"bob bpx cpu")
# the burner uses far more than it requests, in at least one window once metrics-server serves
burn=[get(x,"alice","bpy","compute.cpu") for x in wins]
burn=[b for b in burn if b]
need(any(b["quantity"]>0.05 and b["tags"].get("basis")=="usage" for b in burn),"no window billed the burner on usage: %s"%[(b["quantity"],b["tags"]) for b in burn])
need(all(r["tags"].get("index_version") for r in rows),"index_version tag missing")
if errs:
    print("\n".join("  ASSERT: "+e for e in errs if e)); sys.exit(1)
print("  windows:",len(wins),"records:",len(rows),"retried ids:",len(badids))
PY
grep -q '^host_meter_skipped_containers_total{reason="adapter"} [1-9]' "$WORK/meter.metrics" && pass "adapter-mode containers counted as skipped" || fail "skipped counter"
grep -q '^host_meter_unattributed_containers_total{reason="not_indexed"} [1-9]' "$WORK/meter.metrics" && pass "unattributed containers counted" || fail "unattributed counter"
{ grep -iq 'secret' "$WORK/meter.log" "$WORK/writer.log"; } && fail "a log mentions secrets" || pass "no Secret access attempted"

step "result"
echo "PASS=$PASS FAIL=$FAIL"
[ "$FAIL" = 0 ]
