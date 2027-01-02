#!/usr/bin/env bash
# Tags, blueprint instance and records per resource, on a disposable kind cluster: a real vcluster with a role-enforcing stand-in
# OpenStack and an Openstack object, the released showback, and the collector updated from a release (FROM_VERSION) and rolled back.
#
# Every check is a function that is seen FAILING first, on a planted fault, and only then used ("plant"). The amounts compared are the
# sums per project, metric and window in showback's usage records, against the totals OpenStack states.
#
# Usage: IMAGE=<collector image built from this tree, loaded by this script> bash hack/kind/e2e-resource-records.sh
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-rr}; WORK=${WORK:-$ROOT/hack/.work}; mkdir -p "$WORK"; KCFG="$WORK/rr.kubeconfig"
IMAGE=${IMAGE:?the image of this tree, e.g. cmp-usage-collector:rr}
FROM_VERSION=${FROM_VERSION:-0.14.2} SHOWBACK_VERSION=${SHOWBACK_VERSION:-0.18.1} VOLUME_BLUEPRINT_VERSION=${VOLUME_BLUEPRINT_VERSION:-0.1.1} VCLUSTER_VERSION=0.36.0
KINDNODE=mirror.gcr.io/kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5
NS=krateo-system UIDRE='^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' SECRET=hunter2-must-never-leave
export I=120 # seconds of a usage window: an update inside one window needs the room
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $* ($(date -u +%H:%M:%S))"; }
check() { local t=$1; shift; if "$@"; then pass "$t"; else fail "$t"; fi; }            # the check holds
plant() { local t=$1; shift; if "$@"; then fail "plant not caught: $t"; else pass "plant caught: $t"; fi; } # the check must fail here
k() { kubectl --kubeconfig "$KCFG" "$@"; }
h() { helm --kubeconfig "$KCFG" "$@"; }
CH() { k -n $NS exec deploy/clickhouse -- clickhouse-client -q "$1"; }
until_ok() { local n=$1; shift; for _ in $(seq 1 $((n * I / 60))); do "$@" && return 0; sleep 3; done; return 1; }
trap 'k -n $NS logs deploy/cmp-usage-collector --tail=-1 >"$WORK/collector.log" 2>&1; k get pods -A >"$WORK/pods.txt" 2>&1; [ "${KEEP:-0}" = 1 ] || kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; rm -f "$KCFG"' EXIT

step "0. cluster, images"
kind create cluster --name "$CLUSTER" --image "$KINDNODE" --kubeconfig "$KCFG" --wait 180s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
NODE="$CLUSTER-control-plane"
(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux go build -trimpath -o "$WORK/fake-openstack" ./hack/fake-openstack) || { fail "go build of the stand-in"; exit 1; }
docker exec "$NODE" mkdir -p /opt/cmpuc && docker cp "$WORK/fake-openstack" "$NODE:/opt/cmpuc/fake-openstack" >/dev/null && docker exec "$NODE" chmod 0755 /opt/cmpuc/fake-openstack
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null 2>&1 && pass "image of this tree loaded" || { fail "kind load"; exit 1; }

step "1. a tenant's child with an OpenStack and its Openstack object"
k create ns $NS >/dev/null; k create ns alice >/dev/null; k label ns alice krateo.io/tenant=true krateo.io/tenant-user=alice >/dev/null
h install alice vcluster --repo https://charts.loft.sh --version $VCLUSTER_VERSION -n alice --wait --timeout 10m >/dev/null || fail "vcluster"
until_ok 60 k -n alice get secret vc-alice >/dev/null 2>&1 && pass "vcluster up" || { fail "vcluster kubeconfig"; exit 1; }
childjob() { # name script: runs `kc` = kubectl on the child, in-cluster; prints its output
  k -n alice delete job "$1" --ignore-not-found --wait=true >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: $1, namespace: alice}
spec:
  backoffLimit: 6
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: run
          image: mirror.gcr.io/alpine/k8s:1.37.4@sha256:cab28545efcaa712d0493994d01040683f625ee4db65aa43c37d8e666a65a887
          command: [sh, -c]
          args:
            - |
              kc() { kubectl --server=https://alice.alice.svc:443 --tls-server-name=alice.alice --certificate-authority=/kc/certificate-authority --client-certificate=/kc/client-certificate --client-key=/kc/client-key "\$@"; }
              $2
          volumeMounts: [{name: kc, mountPath: /kc, readOnly: true}, {name: seed, mountPath: /seed, readOnly: true}]
      volumes:
        - {name: kc, secret: {secretName: vc-alice}}
        - {name: seed, secret: {secretName: child-seed, optional: true}}
YAML
  k -n alice wait --for=condition=complete "job/$1" --timeout=300s >/dev/null || return 1
  k -n alice logs "job/$1"
}
LONG=$(printf 'v%.0s' $(seq 80))
WEB='{"id":"a1000000000000000000000000000001","name":"web","tags":["env:prod","team:core","cost.center:42","team/unit:a:b","sp ace:x","bare","long:'$LONG'"],"instances":3,"cores":7,"ram":7168,"gb":43,"fips":2,
 "servers":[{"id":"5e000000-0000-4000-8000-000000000001","vcpus":1,"ram":1024,"tags":["env=test","app=a=b"],"metadata":{"owner":"ada","db_password":"'$SECRET'"}},
            {"id":"5e000000-0000-4000-8000-000000000002","vcpus":2,"ram":2048,"tags":["composition_id=spoof","bad key='$SECRET'"]},
            {"id":"5e000000-0000-4000-8000-000000000003","vcpus":4,"ram":4096}],
 "volumes":[{"id":"b0000000-0000-4000-8000-000000000001","size":20,"metadata":{"owner":"ada","api_token":"'$SECRET'"}},{"id":"b0000000-0000-4000-8000-000000000002","size":10}],
 "snapshots":[{"id":"c0000000-0000-4000-8000-000000000001","size":10}],
 "floating_ips":[{"id":"f1000000-0000-4000-8000-000000000001","tags":["owner=net"]},{"id":"f1000000-0000-4000-8000-000000000002"}]}'
APP='{"id":"a2000000000000000000000000000002","name":"app","tags":["composition_id:spoof","env:dev"],"instances":1,"cores":2,"ram":512,"gb":5,"fips":0,
 "servers":[{"id":"5e000000-0000-4000-8000-000000000004","vcpus":2,"ram":512}],"volumes":[{"id":"b0000000-0000-4000-8000-000000000003","size":5}]}'
DATA=$(python3 -I -c 'import json,sys; print(json.dumps({"projects":[json.loads(a) for a in sys.argv[1:]]}))' '{"id":"a-admin","name":"admin"}' "$WEB" "$APP") # the admin signs in to a project named admin
SRV1=5e000000-0000-4000-8000-000000000001 VOL1=b0000000-0000-4000-8000-000000000001
PW=$(head -c 18 /dev/urandom | base64 | tr -dc 'A-Za-z0-9') # throwaway fixture password, never on disk
{
  k create ns openstack --dry-run=client -o yaml; echo ---
  k -n openstack create secret generic keystone-keystone-admin --dry-run=client -o yaml --from-literal=OS_AUTH_URL=http://keystone-api.openstack.svc.cluster.local:5000/keystone/v3 \
    --from-literal=OS_USERNAME=admin --from-literal="OS_PASSWORD=$PW" --from-literal=OS_PROJECT_NAME=admin --from-literal=OS_USER_DOMAIN_NAME=default \
    --from-literal=OS_PROJECT_DOMAIN_NAME=default --from-literal=OS_REGION_NAME=RegionOne
  cat <<YAML
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: openstacks.composition.krateo.io}
spec:
  group: composition.krateo.io
  scope: Namespaced
  names: {kind: Openstack, plural: openstacks, singular: openstack}
  versions:
    - {name: v0-1-0, served: true, storage: false, schema: &s {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}}
    - {name: v0-2-0, served: true, storage: true, schema: *s}
---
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
          image: mirror.gcr.io/library/busybox:1.38.0@sha256:850f8d5ddea5167d5818f023fbbf809d9dcffc9d3c844e597e26b27b401ab7d5
          command: [/opt/cmpuc/fake-openstack]
          envFrom: [{secretRef: {name: keystone-keystone-admin}}]
          env: [{name: FAKE_NAMESPACE, value: openstack}, {name: FAKE_DATA, value: '$DATA'}]
          volumeMounts: [{name: bin, mountPath: /opt/cmpuc, readOnly: true}]
          readinessProbe: {tcpSocket: {port: 8080}}
      volumes: [{name: bin, hostPath: {path: /opt/cmpuc, type: Directory}}]
YAML
  for s in keystone-api:5000 nova-api:8774 cinder-api:8776 neutron-server:9696 glance-api:9292 placement-api:8778; do
    printf -- '---\napiVersion: v1\nkind: Service\nmetadata: {name: %s, namespace: openstack}\nspec:\n  selector: {app: fake-openstack}\n  ports: [{name: api, port: %s, targetPort: 8080}]\n' "${s%%:*}" "${s##*:}"
  done
} | k -n alice create secret generic child-seed --from-file=seed.yaml=/dev/stdin >/dev/null
childjob seed 'kc apply -f /seed/seed.yaml && kc wait --for=condition=Established crd/openstacks.composition.krateo.io --timeout=60s && printf "apiVersion: composition.krateo.io/v0-1-0\nkind: Openstack\nmetadata: {name: os, namespace: openstack, labels: {krateo.io/composition-version: v0-1-0}}\nspec: {note: x}\n" | kc apply -f -' >/dev/null && pass "child seeded" || { fail "seed"; exit 1; }
k -n alice delete secret child-seed >/dev/null
OSUID=$(childjob uid 'kc -n openstack get openstacks os -o jsonpath={.metadata.uid}'); echo "instance $OSUID"
[[ $OSUID =~ $UIDRE ]] && pass "the Openstack object has a uid" || { fail "uid: $OSUID"; exit 1; }
fakepod() { k -n alice get pods -l vcluster.loft.sh/managed-by=alice -o json | python3 -I -c 'import json,sys; print(next((p["status"].get("podIP","") for p in json.load(sys.stdin)["items"] if p["metadata"]["name"].startswith("fake-openstack") and any(c["type"]=="Ready" and c["status"]=="True" for c in p["status"].get("conditions",[]))),""))'; }
fake_ready() { [ -n "$(fakepod)" ]; }
until_ok 60 fake_ready && pass "stand-in OpenStack ready" || { fail "stand-in OpenStack"; exit 1; }
FIP=$(fakepod)
fakefail() { docker exec "$NODE" curl -fsS -X POST "http://$FIP:8081/fail?prefix=$1&code=$2"; }

step "2. ClickHouse, showback $SHOWBACK_VERSION (writes authorized), the collector $FROM_VERSION"
k -n $NS apply -f - >/dev/null <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata: {name: clickhouse}
spec:
  selector: {matchLabels: {app: clickhouse}}
  template:
    metadata: {labels: {app: clickhouse}}
    spec:
      containers:
        - name: clickhouse
          image: mirror.gcr.io/clickhouse/clickhouse-server:26.11.25.11-alpine@sha256:a0e767d4da1247655e5a57ff43aa0b98744e5b71ee1d42847bd4984943458f81
          env: [{name: CLICKHOUSE_SKIP_USER_SETUP, value: "1"}]
---
apiVersion: v1
kind: Service
metadata: {name: clickhouse}
spec: {selector: {app: clickhouse}, ports: [{name: native, port: 9000}, {name: http, port: 8123}]}
YAML
k -n $NS rollout status deploy/clickhouse --timeout=600s >/dev/null; until_ok 40 CH 'SELECT 1' >/dev/null 2>&1 && pass "clickhouse up" || fail "clickhouse"
h install showback oci://ghcr.io/krateo-platformops/charts/showback --version $SHOWBACK_VERSION -n $NS --set clickhouse.address=clickhouse.$NS.svc:9000 \
  --set-json 'auth.writers=[{"user":"system:serviceaccount:'$NS':cmp-usage-collector","sources":["cmp-usage-collector"]}]' --wait --timeout 10m >"$WORK/showback.txt" 2>&1 \
  && pass "showback $SHOWBACK_VERSION up" || { fail "showback"; tail -5 "$WORK/showback.txt"; }
PRICES="('instances.count',0.01),('vcpu.used',0.1),('ram.used',0.001),('storage.used',0.005),('floating_ips.count',0.02)"
CH "INSERT INTO showback.price_list (price_list_id,blueprint,metric,unit,unit_price,valid_from) SELECT 'p','openstack',p.1,'u',p.2,'2020-01-01 00:00:00' FROM (SELECT arrayJoin([$PRICES]) AS p)" && pass "prices loaded" || fail "prices"
# The grant Kyverno would generate: `get` on this child's kubeconfig by name.
k apply -f - >/dev/null <<'YAML'
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: cuc-kubeconfig, namespace: alice}
rules: [{apiGroups: [""], resources: [secrets], resourceNames: [vc-alice], verbs: [get]}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: cuc-kubeconfig, namespace: alice}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: cuc-kubeconfig}
subjects: [{kind: ServiceAccount, name: cmp-usage-collector, namespace: krateo-system}]
---
apiVersion: v1
kind: ConfigMap
metadata: {name: tag-keys, namespace: krateo-system}
data: {keys: "owner,costcenter,cost-center"}
YAML
rm -rf "$WORK/chart"; cp -r "$ROOT/helm/cmp-usage-collector" "$WORK/chart"; sed -i 's/CHART_VERSION/0.0.0-rr/g' "$WORK/chart/Chart.yaml" "$WORK/chart/values.yaml"
COMMON=(--set showback.url=http://showback.$NS.svc:8080 --set collection.interval=${I}s --set collection.tick=5s --set reader.rotationPeriod=0s
  --set integrity.enabled=false --set alert.enabled=false --set health.enabled=false --set rbac.secretAccess=none)
old() { h upgrade --install cmp-usage-collector oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector --version "$FROM_VERSION" -n $NS "${COMMON[@]}" --wait --timeout 5m >"$WORK/helm.txt" 2>&1 || { tail -5 "$WORK/helm.txt"; return 1; }; }
new() { h upgrade --install cmp-usage-collector "$WORK/chart" -n $NS "${COMMON[@]}" --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" "$@" --wait --timeout 5m >"$WORK/helm.txt" 2>&1 || { tail -5 "$WORK/helm.txt"; return 1; }; }
ON=(--set collection.resourceRecords.enabled=true --set collection.resourceRecords.publishedTagKeys.namespace=$NS --set collection.resourceRecords.publishedTagKeys.name=tag-keys)
status() { k get --raw "/api/v1/namespaces/$NS/services/cmp-usage-collector:8080/proxy/status"; }
st() { status 2>/dev/null | python3 -I -c 'import json,sys; i=[x for x in json.load(sys.stdin)["installs"] if x["tenant"]=="alice"]; v=i[0].get(sys.argv[1]) if i else None; print(json.dumps(v) if isinstance(v,(dict,list,bool)) else v)' "$1" 2>/dev/null; }
now_window() { local n; n=$(date -u +%s); echo $((n - n % I)); }
early() { until_ok 30 bash -c '[ $(($(date -u +%s) % I)) -lt 12 ]'; } # a fresh window: the steps below stay inside it
complete() { [ "$(st complete)" = true ] && [ "$(st window)" = "$(date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ)" ]; }
sent_now() { early; until_ok 10 complete "$(now_window)"; } # a fresh window whose records are already sent

T=showback.usage_records
WANT='web instances.count 3
web vcpu.used 7
web ram.used 7168
web storage.used 43
web floating_ips.count 2
app instances.count 1
app vcpu.used 2
app ram.used 512
app storage.used 5
app floating_ips.count 0
admin instances.count 0
admin vcpu.used 0
admin ram.used 0
admin storage.used 0
admin floating_ips.count 0'
sums() { CH "SELECT tags['cmp.krateo.io/openstack-project'] || ' ' || metric || ' ' || toString(sum(quantity)) FROM $T FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 GROUP BY tags['cmp.krateo.io/openstack-project'], metric" | sort; }
sum_is_total() { diff <(sums "$1") <(sort <<<"$WANT") >"$WORK/diff.txt" 2>&1; }
rows() { CH "SELECT count() FROM $T FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 AND ${2:-1}"; }
all_have_instance() { [ "$(rows "$1")" -gt 0 ] && [ "$(rows "$1" "composition_id!='$OSUID'")" = 0 ]; }
tag_is() { [ "$(CH "SELECT DISTINCT tags['$4'] FROM $T FINAL WHERE toUnixTimestamp(window_start)=$1 AND resource_id='$2' AND metric='$3'")" = "$5" ]; }
per_resource() { [ "$(rows "$1" "resource_id='$SRV1'")" = 3 ] && [ "$(rows "$1" "resource_id='$VOL1'")" = 1 ]; }
# The project records' tags (without the instance, which showback adds to them).
tags_of() { CH "SELECT tags['cmp.krateo.io/openstack-project'], metric, toString(arraySort(arrayZip(mapKeys(mapFilter((k,v) -> k NOT IN ('composition_id','cmp.krateo.io/project-row'), tags)), mapValues(mapFilter((k,v) -> k NOT IN ('composition_id','cmp.krateo.io/project-row'), tags))))) FROM $T FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 ORDER BY 1, 2"; }
# Everything a record says, but for the instance, the tag that marks a project's own record (checked apart: project_rows) and the moment it was written.
records_of() { CH "SELECT * EXCEPT (ingested_at, composition_id, tags), toString(arraySort(arrayZip(mapKeys(mapFilter((k,v) -> k NOT IN ('composition_id','cmp.krateo.io/project-row'), tags)), mapValues(mapFilter((k,v) -> k NOT IN ('composition_id','cmp.krateo.io/project-row'), tags))))) FROM $T FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 ORDER BY record_id FORMAT TSV"; }
# The same with nothing left out but when it was written and the instance's column: what an update changes, for the log.
raw_of() { CH "SELECT tags['cmp.krateo.io/openstack-project'], metric, k, tags[k] FROM $T FINAL ARRAY JOIN mapKeys(tags) AS k WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 ORDER BY ALL"; }
project_rows() { [ "$(rows "$1" "tags['cmp.krateo.io/project-row']='true'")" = "$2" ]; }
same_records() { [ -s "$WORK/records-before.txt" ] && diff "$WORK/records-before.txt" <(records_of "$1") >"$WORK/diff-records.txt" 2>&1; }
same_tags() { [ -s "$WORK/tags-before.txt" ] && diff "$WORK/tags-before.txt" <(tags_of "$1") >"$WORK/diff-tags.txt" 2>&1; }
spoofed() { [ "$(rows "$1" "tags['composition_id']='spoof'")" -gt 0 ]; }
no_secret() { ! grep -qF "$SECRET" "$1"; }
# What a window costs, from the rated records: 8.9 for the totals above at the prices loaded.
RT=showback.showback_records
cost() { CH "SELECT round(sum(cost),6) FROM $RT FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1"; }
costs() { [ "$(cost "$1")" = 8.9 ]; }
one_each() { [ "$(CH "SELECT count(), uniqExact(record_id), countIf(rated=1) FROM $RT FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 FORMAT CSV")" = "$2,$2,$2" ]; }
# The daily rollup, refreshed now, against the sum of the rated records, each id once (FINAL) or as often as it was written.
rollup_is() { CH "SYSTEM REFRESH VIEW showback.mv_showback_daily" && CH "SYSTEM WAIT VIEW showback.mv_showback_daily" && \
  [ "$(CH "SELECT round(sum(cost),4) FROM showback.showback_daily WHERE tenant='alice'")" = "$(CH "SELECT round(sum(cost),4) FROM showback.showback_records $1 WHERE tenant='alice'")" ]; }
# A copy of the table to plant faults in.
planted() { CH "DROP TABLE IF EXISTS default.planted"; CH "CREATE TABLE default.planted AS showback.usage_records ENGINE=ReplacingMergeTree ORDER BY (org,tenant,blueprint,metric,resource_id,window_start,record_id)"; CH "INSERT INTO default.planted SELECT * FROM showback.usage_records FINAL WHERE toUnixTimestamp(window_start)=$1"; T=default.planted; }
unplanted() { T=showback.usage_records; }

check "collector $FROM_VERSION installed" old
W0=$(now_window); until_ok 40 bash -c "[ \$(date -u +%s) -gt $((W0 + I)) ]"; W0=$((W0 + I))
until_ok 25 sum_is_total $W0; check "$FROM_VERSION: the sums are OpenStack's totals" sum_is_total $W0
planted $W0; CH "INSERT INTO default.planted SELECT * REPLACE('x' AS record_id, 0.0009765625 AS quantity) FROM default.planted WHERE metric='vcpu.used' LIMIT 1"
plant "a sum that is off by 1/1024" sum_is_total $W0; unplanted
plant "$FROM_VERSION has no instance on its records" all_have_instance $W0
check "$FROM_VERSION: the window costs 8.9" costs $W0
[ "$FAIL" = 0 ] || { status; echo; fail "the released version does not collect here: nothing below would say anything"; exit 1; }
CH "SYSTEM STOP MERGES showback.usage_records"; CH "SYSTEM STOP MERGES showback.showback_records" # keeps every sending visible

step "3. update inside a window, setting off"
early; W1=$(now_window); until_ok 15 sum_is_total "$W1"; N1=$(rows "$W1"); tags_of "$W1" >"$WORK/tags-before.txt"; records_of "$W1" >"$WORK/records-before.txt"; raw_of "$W1" >"$WORK/raw-before.txt"; cat "$WORK/tags-before.txt"
check "before the update the window costs 8.9" costs "$W1"
check "control: $FROM_VERSION sends the odd project tags" grep -q "cost.center.*sp ace.*team/unit" "$WORK/tags-before.txt"
check "control: $FROM_VERSION lets a project tag stand for composition_id" spoofed "$W1"
check "control: $FROM_VERSION marks no record as a project's own" project_rows "$W1" 0
check "updated, setting off" new
until_ok 25 all_have_instance "$W1"
same_rows() { [ "$(rows "$1")" = "$2" ]; }
check "the window of the update: every record has the instance" all_have_instance "$W1"
check "the window of the update: sums unchanged" sum_is_total "$W1"
check "the window of the update: $N1 records before and after" same_rows "$W1" "$N1"
raw_of "$W1" >"$WORK/raw-after.txt"; echo "every tag that differs from $FROM_VERSION, by project, metric, key and value (< before, > after):"; diff "$WORK/raw-before.txt" "$WORK/raw-after.txt" | grep '^[<>]'
only_known() { [ -s "$WORK/raw-after.txt" ] && [ "$(diff "$WORK/raw-before.txt" "$1" | grep '^[<>]' | cut -f3 | sort -u | tr '\n' ' ')" = "cmp.krateo.io/project-row composition_id " ]; }
check "the window of the update: no key differs but project-row (new) and composition_id (reserved since 0.15.0)" only_known "$WORK/raw-after.txt"
sed '1s/\t[^\t]*$/\tx/' "$WORK/raw-after.txt" >"$WORK/raw-planted.txt"; plant "one more key with another value" only_known "$WORK/raw-planted.txt"
check "the window of the update: every project tag as in $FROM_VERSION" same_tags "$W1"
planted "$W1"; CH "ALTER TABLE default.planted UPDATE tags = mapFilter((k,v) -> k!='cost.center', tags) WHERE 1 SETTINGS mutations_sync=2"
plant "one tag key dropped" same_tags "$W1"; unplanted
check "the window of the update: and one tag more on each, cmp.krateo.io/project-row" project_rows "$W1" "$N1"
planted "$W1"; CH "ALTER TABLE default.planted UPDATE tags = mapFilter((k,v) -> k!='cmp.krateo.io/project-row', tags) WHERE metric='ram.used' AND resource_id='a2000000000000000000000000000002' SETTINGS mutations_sync=2"
plant "one record without it" project_rows "$W1" "$N1"; unplanted
check "the window of the update: every record as in $FROM_VERSION in all columns but the instance and that tag" same_records "$W1"
sendings() { CH "SELECT countIf(composition_id='$OSUID') = 15 AND countIf(composition_id!='$OSUID') >= 30 FROM showback.usage_records WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1"; }
check "control: the window was sent by $FROM_VERSION, by the new version, and once more with the instance" test "$(sendings "$W1")" = 1
check "the window of the update: each id is one rated record" one_each "$W1" 15
check "the window of the update: it still costs 8.9" costs "$W1"
CH "DROP TABLE IF EXISTS default.rated"; CH "CREATE TABLE default.rated ENGINE=ReplacingMergeTree ORDER BY record_id AS SELECT * FROM showback.showback_records FINAL WHERE toUnixTimestamp(window_start)=$W1"
RT=default.rated; check "control: the copy of the rated records costs 8.9" costs "$W1"
CH "INSERT INTO default.rated SELECT * REPLACE('x' AS record_id) FROM default.rated WHERE metric='vcpu.used' AND cost > 0 LIMIT 1"
check "control: the doubled record costs something" test "$(CH "SELECT count() = 1 AND sum(cost) > 0 FROM default.rated FINAL WHERE record_id='x'")" = 1
plant "one rated record under a second id: count" one_each "$W1" 15
plant "one rated record under a second id: cost" costs "$W1"; RT=showback.showback_records
sent_now; check "the daily rollup counts each id once" rollup_is FINAL
plant "the daily rollup against every sending" rollup_is ""
CH "SYSTEM START MERGES showback.usage_records"; CH "SYSTEM START MERGES showback.showback_records"
planted "$W1"; CH "ALTER TABLE default.planted UPDATE unit = 'x' WHERE metric='ram.used' AND resource_id='a2000000000000000000000000000002' SETTINGS mutations_sync=2"
plant "one record with another unit" same_records "$W1"; unplanted
plant "the reserved key still taken from a tag" spoofed "$W1"
plant "record count off by one" same_rows "$W1" $((N1 + 1))
check "/status names the instance" test "$(st compositionId)" = "$OSUID"

step "4. switched on inside a window"
early; W2=$(now_window); until_ok 15 sum_is_total "$W2"
plant "no records per resource while off" per_resource "$W2"
check "switched on" new "${ON[@]}"
until_ok 25 per_resource "$W2"
check "records per resource" per_resource "$W2"
check "sums unchanged by switching on" sum_is_total "$W2"
check "every record has the instance" all_have_instance "$W2"
W3=$((W2 + I)); until_ok 40 per_resource $W3; check "next window: sums" sum_is_total $W3; check "next window: resource by resource it costs the same" costs $W3
check "server tag split at the first =" tag_is $W3 $SRV1 vcpu.used app a=b
check "a dot in a key stays" tag_is $W3 $SRV1 vcpu.used cost.center 42
check "a server's tag wins over its project's" tag_is $W3 $SRV1 vcpu.used env test
check "the project's tag is on resources without one" tag_is $W3 $VOL1 storage.used env prod
check "a published metadata key is a tag" tag_is $W3 $VOL1 storage.used owner ada
planted $W3; CH "ALTER TABLE default.planted UPDATE tags = mapFilter((k,v) -> k!='owner', tags) WHERE 1 SETTINGS mutations_sync=2"
plant "a lost tag" tag_is $W3 $VOL1 storage.used owner ada; unplanted
check "the last remaining 3 GiB stay on the project" test "$(CH "SELECT quantity FROM $T FINAL WHERE toUnixTimestamp(window_start)=$W3 AND resource_id='a1000000000000000000000000000001' AND metric='storage.used'")" = 3
check "the reserved composition_id tag was not taken" test "$(rows $W3 "tags['composition_id']='spoof'")" = 0

step "5. what leaves the cloud"
evs() { childjob events 'kc -n openstack get events --field-selector involvedObject.name=os -o json'; }
evs >"$WORK/events.json"
reasons() { python3 -I -c 'import json,sys; print(" ".join(sorted(e["reason"] for e in json.load(open(sys.argv[1]))["items"] if e["involvedObject"]["uid"]==sys.argv[2] and e["involvedObject"]["kind"]=="Openstack")))' "$1" "$2"; }
one_event() { [ "$(reasons "$WORK/events.json" "$1")" = "UsageTagsNotSent UsageTagsNotSent" ]; }
check "two Events about tags left out on the Openstack object: one with the setting off, one when it changed" one_event "$OSUID"
plant "an Event about another uid" one_event 00000000-0000-4000-8000-000000000000
{ CH "SELECT * FROM $T FORMAT JSONEachRow"; status; k get --raw "/api/v1/namespaces/$NS/services/cmp-usage-collector:8080/proxy/metrics"; k -n $NS logs deploy/cmp-usage-collector; cat "$WORK/events.json"
  k -n cmp-usage-readers get secrets -l app.kubernetes.io/component=usage-windows -o json | python3 -I -c 'import json,sys,base64,gzip
for s in json.load(sys.stdin)["items"]: print("WINDOWS", gzip.decompress(base64.b64decode(s["data"]["windows"])).decode())'; } >"$WORK/everything.txt"
check "control: records, status, metrics and windows are in the text searched" test "$(grep -cE "$SRV1|cmp_usage_collector_tags_not_sent|tagsNotSent|^WINDOWS" "$WORK/everything.txt")" -ge 4
check "no metadata value or rejected tag left the cloud" no_secret "$WORK/everything.txt"
check "no server or volume name left the cloud" bash -c "! grep -q name-that-stays-in-the-cloud '$WORK/everything.txt'"
{ cat "$WORK/everything.txt"; echo "$SECRET"; } >"$WORK/planted.txt"; plant "the metadata value in the text" no_secret "$WORK/planted.txt"

step "6. unreadable tags: held, sent later"
sent_now; fakefail /nova/v2.1/servers 500; W4=$(($(now_window) + I))
held() { [ "$(st heldParts)" = 3 ]; }
until_ok 40 bash -c "[ \$(date -u +%s) -ge $((W4 + 20)) ]"
check "the compute totals of three projects are held" held
no_compute() { [ "$(rows "$1" "metric='vcpu.used'")" = 0 ] && [ "$(rows "$1" "metric='storage.used'")" -gt 0 ]; }
check "compute is not sent, storage is" no_compute $W4
plant "compute in a normal window" no_compute $W3
k -n $NS delete pod -l app.kubernetes.io/name=cmp-usage-collector --wait=true >/dev/null; k -n $NS rollout status deploy/cmp-usage-collector --timeout=120s >/dev/null
fakefail /nova/v2.1/servers 0
until_ok 50 sum_is_total $W4
check "after a restart the held window was sent: sums" sum_is_total $W4
check "with its tags" tag_is $W4 $SRV1 vcpu.used app a=b
check "nothing is held any more" bash -c "[ '$(st heldParts)' = 0 ]"

step "6b. tags unreadable for more than 24 hours: the total whole, marked, final"
# A kind run cannot wait a day: with the collector stopped, a total of 25 hours ago is put among the held ones.
STORE=cmp-usage-readers; WEBID=a1000000000000000000000000000001; NOTREAD=cmp.krateo.io/resource-tags
sent_now; fakefail /nova/v2.1/servers 500
k -n $NS scale deploy/cmp-usage-collector --replicas=0 >/dev/null; k -n $NS wait --for=delete pod -l app.kubernetes.io/name=cmp-usage-collector --timeout=120s >/dev/null 2>&1
WOLD=$(($(now_window) - 90000)); HELD=$(k -n $STORE get secrets -l app.kubernetes.io/component=usage-windows -o name)
k -n $STORE get "$HELD" -o json | python3 -I -c 'import sys,json,gzip,base64
w=json.loads(gzip.decompress(base64.b64decode(json.load(sys.stdin)["data"]["windows"])))
w["held"]=[{"w":int(sys.argv[1]),"p":sys.argv[2],"s":"compute","q":[2,5,4099]}]+(w.get("held") or [])
print(json.dumps({"data":{"windows":base64.b64encode(gzip.compress(json.dumps(w).encode())).decode()}}))' "$WOLD" "$WEBID" >"$WORK/held.json"
k -n $STORE patch "$HELD" --type merge --patch-file "$WORK/held.json" >/dev/null && pass "a total of 25 hours ago is held" || fail "patch the held totals"
k -n $NS scale deploy/cmp-usage-collector --replicas=1 >/dev/null; k -n $NS rollout status deploy/cmp-usage-collector --timeout=180s >/dev/null
whole() { [ "$(CH "SELECT metric, quantity, tags['$NOTREAD'], tags['env'] FROM $T FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 ORDER BY metric FORMAT CSV" | tr -d '"' | tr '\n' ' ')" = "instances.count,2,not-read,prod ram.used,4099,not-read,prod vcpu.used,5,not-read,prod " ]; }
until_ok 50 whole "$WOLD"; check "sent whole on the project, marked, with the project's tags" whole "$WOLD"
planted "$WOLD"; CH "ALTER TABLE default.planted UPDATE tags = mapFilter((k,v) -> k!='$NOTREAD', tags) WHERE 1 SETTINGS mutations_sync=2"
plant "the mark missing" whole "$WOLD"; unplanted
check "/status names it" bash -c "grep -q '\"parts\": 1' <<<'$(st sentWhole)'"
evs >"$WORK/events.json"
notsplit_event() { python3 -I -c 'import json,sys
m=[e["message"] for e in json.load(open(sys.argv[1]))["items"] if e["reason"]=="UsageNotSplit"]
sys.exit(0 if len(m)==1 and "alice" in m[0] and sys.argv[2] in m[0] and "4099" not in m[0] else 1)' "$WORK/events.json" "$1"; }
check "one Event names tenant and window, no amount" notsplit_event "$(date -u -d "@$WOLD" +%Y-%m-%dT%H:%M:%SZ)"
plant "an Event about another window" notsplit_event 2020-01-01T00:00:00Z
fakefail /nova/v2.1/servers 0; WA=$(($(now_window) + I)); until_ok 50 per_resource $WA; until_ok 50 complete $((WA + I))
check "control: tags readable again, new windows are split" per_resource $WA
check "two windows later still whole, not split afterwards" whole "$WOLD"

step "7. maximum per tenant"
check "maximum 3" new "${ON[@]}" --set collection.resourceRecords.maxPerTenant=3
W5=$(($(now_window) + I)); until_ok 40 complete $W5
check "sums above the maximum" sum_is_total $W5
over() { [ "$(st partsOverLimit)" -gt 0 ] 2>/dev/null && [ "$(rows "$1" "resource_id='$VOL1'")" = 0 ]; }
check "reported, and the volumes stay in the project's total" over $W5
evs >"$WORK/events.json"; check "reported as an Event" grep -q UsageResourceLimit "$WORK/events.json"
check "back to the default maximum" new "${ON[@]}"

step "7b. costs by tag: three volumes ordered with the volume blueprint $VOLUME_BLUEPRINT_VERSION, cost-center A, B and none; later A becomes C"
# The released blueprint is installed in the child as the platform does it, with the label on the composition. It renders what the Cinder
# provider has to write; the provider itself is not here: "ordered" puts exactly those volumes and that metadata into the stand-in.
k -n alice create secret generic child-seed --from-file=order.sh=/dev/stdin >/dev/null <<'SH'
set -e
export KUBECONFIG=/tmp/kube HOME=/tmp; exec 3>&1 >/tmp/order.log 2>&1; trap 'rc=$?; [ $rc = 0 ] || tail -20 /tmp/order.log >&3' EXIT
kubectl config set-cluster c --server=https://alice.alice.svc:443 --tls-server-name=alice.alice --certificate-authority=/kc/certificate-authority
kubectl config set-credentials u --client-certificate=/kc/client-certificate --client-key=/kc/client-key
kubectl config set-context x --cluster=c --user=u; kubectl config use-context x
G=tenant.blockstorage.openstack.krateo.io
crd() { # group version kind plural
  printf 'apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata: {name: %s.%s}\nspec:\n  group: %s\n  scope: Namespaced\n  names: {kind: %s, plural: %s}\n  versions: [{name: %s, served: true, storage: true, schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}}]\n---\n' "$4" "$1" "$1" "$3" "$4" "$2"
}
{ crd $G v3-0 Volume volumes; crd $G v3-0 VolumeMetadataItem volumemetadataitems; crd composition.krateo.io v0-1-1 OpenstackVolume openstackvolumes; } | kubectl apply -f -
kubectl wait --for=condition=Established --timeout=60s crd/volumes.$G crd/volumemetadataitems.$G crd/openstackvolumes.composition.krateo.io
for n in krateo-system orders; do kubectl create ns $n --dry-run=client -o yaml | kubectl apply -f -; done
kubectl -n krateo-system create configmap cmp-tag-properties --from-literal=keys=owner,cost-center --dry-run=client -o yaml | kubectl apply -f -
echo "$ORDERS" | tr ';' '\n' | while read -r name size tag id; do
  label=""; [ "$tag" = - ] || label=", cost-center: \"$tag\""
  printf 'apiVersion: composition.krateo.io/v0-1-1\nkind: OpenstackVolume\nmetadata: {name: %s, namespace: orders, labels: {not-listed: stays-here%s}}\n' "$name" "$label" | kubectl apply -f -
  order() { helm upgrade --install "$name" oci://ghcr.io/krateo-blueprints/charts/openstack-volume --version "$VERSION" -n orders --set volume.name="$name" --set volume.size="$size" \
    --set global.compositionApiVersion=composition.krateo.io/v0-1-1 --set global.compositionKind=OpenstackVolume --set global.compositionNamespace=orders --set global.compositionName="$name" --set global.compositionId="$id" </dev/null; }
  order
  kubectl -n orders patch volumes.$G "$name" --type=merge -p "{\"status\":{\"volume\":{\"id\":\"$id\"}}}" # the cloud answers with the id
  order
done
kubectl -n orders get volumes.$G,volumemetadataitems.$G -o json | jq -c '.items as $i | [$i[] | select(.kind == "Volume") | .status.volume.id as $id
  | {id: $id, size: .spec.volume.size, metadata: ([$i[] | select(.kind == "VolumeMetadataItem" and .spec.volume_id == $id) | {(.spec.key): .spec.value}] | add // {})}] | sort_by(.id)' >&3
SH
VA=d0000000-0000-4000-8000-00000000000a VB=d0000000-0000-4000-8000-00000000000b VN=d0000000-0000-4000-8000-00000000000c
orders() { childjob order "VERSION=$VOLUME_BLUEPRINT_VERSION ORDERS=\"disk-a 10 $1 $VA;disk-b 20 B $VB;disk-n 5 - $VN\"; . /seed/order.sh" | tail -1; }
project() { docker exec -i "$NODE" curl -fsS -X POST --data-binary @- "http://$FIP:8081/project"; }
# The project "web" with these volumes and nothing else; its total is theirs, 35 GiB.
ordered() { python3 -I -c 'import json,sys; print(json.dumps({"id":"a1000000000000000000000000000001","name":"web","tags":["team:core"],"gb":35,"volumes":json.loads(sys.argv[1])}))' "$1" | project; }
metadata_is() { [ "$(python3 -I -c 'import json,sys; print(" ".join(str(v["size"])+":"+",".join(k+"="+x for k,x in sorted(v["metadata"].items())) for v in json.loads(sys.argv[1])))' "$1" 2>/dev/null)" = "$2" ]; }
FIRST=$(orders A); echo "$FIRST"; SECOND=$(orders C); echo "$SECOND"
check "the blueprint writes the listed label of each order on its volume, and no other label" metadata_is "$FIRST" "10:cost-center=A 20:cost-center=B 5:"
check "after the change of the label it writes C" metadata_is "$SECOND" "10:cost-center=C 20:cost-center=B 5:"
center() { [ "$(CH "SELECT arrayStringConcat(groupUniqArray(if(mapContains(tags,'cost-center'),tags['cost-center'],'-')),',') FROM $T FINAL WHERE resource_id='$2' AND metric='storage.used' AND toUnixTimestamp(window_start)=$1")" = "$3" ]; }
sent_now; check "ordered" ordered "$FIRST"; WT=$(($(now_window) + I)); until_ok 50 center $WT $VA A; until_ok 50 complete $((WT + I))
check "changed in the middle of the month" ordered "$SECOND"; WC=$(($(now_window) + I)); until_ok 50 center $WC $VA C; sent_now
check "the window before the change keeps A" center $((WC - I)) $VA A
check "the window after the change has C" center $WC $VA C
check "the volume without the tag has a record without it" center $WC $VN -
for v in daily daily_by_tag daily_by_tags; do CH "SYSTEM REFRESH VIEW showback.mv_showback_$v"; CH "SYSTEM WAIT VIEW showback.mv_showback_$v"; done
# The report, as the costs page asks for it, and what it must say: GiB of the usage records times the price, per tag.
D0=$(date -u -d '-3 days' +%F) D1=$(date -u -d '+2 days' +%F)
api() { k get --raw "/api/v1/namespaces/$NS/services/showback:8080/proxy/v1/$1?tenant=alice&metric=storage.used&from=$D0&to=$D1${2:-}"; }
api showback "&granularity=daily&tagKey=cost-center" >"$WORK/by-tag.json"; api showback "&granularity=daily" >"$WORK/total.json"; api showback "&granularity=daily&tag=cost-center:B" >"$WORK/only-b.json"; api tags >"$WORK/tags.json"
CH "SELECT if(mapContains(tags,'cost-center'),tags['cost-center'],'without') AS c, sum(quantity), countIf(resource_id='$VA'), countIf(resource_id='$VB'), countIf(resource_id='$VN') FROM $T FINAL WHERE tenant='alice' AND metric='storage.used' GROUP BY c ORDER BY c FORMAT TSV" >"$WORK/by-tag-records.txt"
cat >"$WORK/report.py" <<'PY'
import json, sys
d, fault = sys.argv[1], sys.argv[2]
load = lambda n: json.load(open(f"{d}/{n}.json"))["items"]
got, price = {}, 0.005
for i in load("by-tag"):
    key = "without" if i.get("untagged") else i["tagValue"]
    got[key] = got.get(key, 0) + i["cost"]
rec = {c: (float(q), int(a), int(b), int(n)) for c, q, a, b, n in (l.rstrip("\n").split("\t") for l in open(f"{d}/by-tag-records.txt"))}
a, c, b, n = rec["A"][1], rec["C"][1], rec["B"][2], rec["without"][3]  # windows of each volume, by its tag at that time
want = {"A": a * 10 * price, "B": b * 20 * price, "C": c * 10 * price, "without": rec["without"][0] * price}
if fault == "without-lost": want["without"] -= n * 5 * price
if fault == "whole-month-C": want["C"] += want.pop("A")
total = sum(i["cost"] for i in load("total"))
only_b = sum(i["cost"] for i in load("only-b"))
offered = sorted(v["value"] for e in load("tags") if e["key"] == "cost-center" for v in e["values"])
same = lambda x, y: abs(x - y) < 1e-6
print("windows: A", a, "C", c, "B", b, "without", n, "| report", {k: round(v, 6) for k, v in sorted(got.items())}, "| wanted", {k: round(v, 6) for k, v in sorted(want.items())}, "| total", round(total, 6))
ok = (min(a, b, c, n) >= 1 and a + c == b == n and set(got) == set(want) and all(same(got[k], want[k]) for k in want)
      and same(sum(got.values()), total) and same(only_b, want["B"]) and offered == ["A", "B", "C"])
sys.exit(0 if ok else 1)
PY
report() { python3 -I "$WORK/report.py" "$WORK" "$1"; }
check "costs by tag: A, B and C have their amounts, the rest is \"without\", together the total; C counts from the change on" report none
plant "the volume without the tag missing from the report" report without-lost
plant "the new tag taken for the whole month" report whole-month-C
k -n alice delete secret child-seed >/dev/null; sent_now; project <<<"$WEB"; WR=$(($(now_window) + I)); until_ok 50 sum_is_total $WR; check "the project is as before" sum_is_total $WR

step "8. rights"
can() { [ "$(k auth can-i "$@" --as=system:serviceaccount:$NS:cmp-usage-collector 2>/dev/null)" = yes ]; }
check "may read the one ConfigMap" can get configmap/tag-keys -n $NS
plant "may read another ConfigMap" can get configmap/other -n $NS
plant "may list Secrets in its store" can list secrets -n cmp-usage-readers
plant "may delete Secrets in its store" can delete secrets -n cmp-usage-readers

step "9. the way back: off, window boundary, $FROM_VERSION"
early; W6=$(now_window); until_ok 15 per_resource "$W6"
check "switched off" new
until_ok 10 complete "$W6"
check "the window of the switch counts once" sum_is_total "$W6"; check "and costs 8.9" costs "$W6"
W7=$((W6 + I)); until_ok 40 complete $W7; check "the next window: totals" sum_is_total $W7
plant "records per resource after switching off" per_resource $W7
history() { CH "SELECT * EXCEPT (ingested_at) FROM showback.usage_records FINAL WHERE toUnixTimestamp(window_start) < $W7 ORDER BY record_id FORMAT JSONEachRow"; echo RATED; CH "SELECT * EXCEPT (rated_at) FROM showback.showback_records FINAL WHERE toUnixTimestamp(window_start) < $W7 ORDER BY record_id FORMAT JSONEachRow"; }
history >"$WORK/history-before.txt"; echo "records before the rollback window, usage and rated: $(grep -c record_id "$WORK/history-before.txt")"
check "control: marked records and records with an instance are among them" bash -c "grep -q not-read '$WORK/history-before.txt' && grep -q '\"composition_id\":\"$OSUID\"' '$WORK/history-before.txt'"
check "rolled back to $FROM_VERSION" old
until_ok 5 false; check "the window of the rollback counts once" sum_is_total $W7; check "and costs 8.9, each id one rated record" costs $W7; check "fifteen rated records" one_each $W7 15
W8=$(($(now_window) + I)); until_ok 40 sum_is_total $W8; check "$FROM_VERSION afterwards: sums" sum_is_total $W8; check "$FROM_VERSION afterwards: the window costs 8.9" costs $W8
echo "the window of the rollback: $(rows $W7) records, $(rows $W7 "composition_id=''") of them without an instance (sent again by $FROM_VERSION)"
history >"$WORK/history-after.txt"
same_history() { [ -s "$WORK/history-before.txt" ] && cmp -s "$WORK/history-before.txt" "$1"; }
check "$FROM_VERSION leaves every earlier record as it is, the marked ones and those with an instance too, usage and rated" same_history "$WORK/history-after.txt"
sed '0,/not-read/s//read/' "$WORK/history-after.txt" >"$WORK/history-planted.txt"; plant "one earlier record changed" same_history "$WORK/history-planted.txt"
plain() { [ "$(rows "$1")" = 15 ] && [ "$(rows "$1" "composition_id!='' AND composition_id!='spoof'")" = 0 ] && [ "$(rows "$1" "mapContains(tags,'$NOTREAD')")" = 0 ]; }
check "$FROM_VERSION writes its own records again: fifteen, no instance, no mark" plain $W8
plant "records with an instance" plain $W3
check "$FROM_VERSION collects without an error" test "$(st lastResult)" = success

step "10. the control: rolling back without switching off first counts a window twice"
check "updated and on again" new "${ON[@]}"
W9=$(($(now_window) + I)); until_ok 45 per_resource $W9
check "rolled back at once" old
until_ok 8 false
plant "the documented order skipped" sum_is_total $W9; cat "$WORK/diff.txt"

echo; echo "RESULT pass=$PASS fail=$FAIL"; [ "$FAIL" = 0 ]
