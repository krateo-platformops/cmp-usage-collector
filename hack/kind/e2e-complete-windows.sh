#!/usr/bin/env bash
# Usage windows of an OpenStack that did not answer, filled afterwards: two customers with the same stand-in OpenStack, one of them cut off
# for three windows while servers and volumes come and go on both, and the collector restarted in between. The customer that was never cut
# off says what the figures have to be, window by window, in usage and in cost.
#
# Every check is a function that is seen FAILING first, on a planted fault, and only then used ("plant").
#
# Usage: IMAGE=<collector image built from this tree, loaded by this script> bash hack/kind/e2e-complete-windows.sh
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd)
CLUSTER=${CLUSTER:-cmpuc-cw}; WORK=${WORK:-$ROOT/hack/.work}; mkdir -p "$WORK"; KCFG="$WORK/cw.kubeconfig"
IMAGE=${IMAGE:?the image of this tree, e.g. cmp-usage-collector:cw}
SHOWBACK_VERSION=${SHOWBACK_VERSION:-0.18.1} VCLUSTER_VERSION=0.36.0
KINDNODE=${KINDNODE:-mirror.gcr.io/kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5}
NODE_SETUP=${NODE_SETUP:-} # a command that gets the cluster's name once it is up, e.g. to load images
NS=krateo-system TENANTS="alice bob"
export I=120 # seconds of a usage window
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
logs() { cat "$WORK"/collector-*.log 2>/dev/null; k -n $NS logs deploy/cmp-usage-collector --tail=-1; }
trap 'logs >"$WORK/collector.log" 2>&1; k get pods -A >"$WORK/pods.txt" 2>&1; [ "${KEEP:-0}" = 1 ] || kind delete cluster --name "$CLUSTER" --kubeconfig "$KCFG" >/dev/null 2>&1; rm -f "$KCFG"' EXIT
rm -f "$WORK"/collector-*.log

step "0. cluster, images"
kind create cluster --name "$CLUSTER" --image "$KINDNODE" --kubeconfig "$KCFG" --wait 180s >/dev/null 2>&1 || { fail "kind create"; exit 1; }
[ -z "$NODE_SETUP" ] || "$NODE_SETUP" "$CLUSTER" || { fail "node setup"; exit 1; }
NODE="$CLUSTER-control-plane"
(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux go build -trimpath -o "$WORK/fake-openstack" ./hack/fake-openstack) || { fail "go build of the stand-in"; exit 1; }
docker exec "$NODE" mkdir -p /opt/cmpuc && docker cp "$WORK/fake-openstack" "$NODE:/opt/cmpuc/fake-openstack" >/dev/null && docker exec "$NODE" chmod 0755 /opt/cmpuc/fake-openstack
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null 2>&1 && pass "image of this tree loaded" || { fail "kind load"; exit 1; }

step "1. two customers with the same OpenStack"
# What both OpenStacks hold. "create", "delete" and "drop" change it: a server more, a server less (Nova keeps a deleted server for who asks
# for changes), a volume less (Cinder keeps nothing of it).
cat >"$WORK/cloud.py" <<'PY'
import datetime, json, sys
state, what = sys.argv[1:3]
now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
if what == "new":
    s = {"web": {"id": "a1000000000000000000000000000001", "name": "web", "tags": ["env:prod"], "rest": 3,
                 "servers": [{"id": "5e000000-0000-4000-8000-%012d" % i, "vcpus": i, "ram": 1024 * i} for i in (1, 2, 4)],
                 "volumes": [{"id": "b0000000-0000-4000-8000-000000000001", "size": 20}], "floating_ips": [{"id": "f1000000-0000-4000-8000-000000000001"}]},
         "app": {"id": "a2000000000000000000000000000002", "name": "app", "tags": ["env:dev"], "rest": 0,
                 "servers": [{"id": "5e000000-0000-4000-8000-000000000009", "vcpus": 2, "ram": 512}],
                 "volumes": [{"id": "b0000000-0000-4000-8000-000000000005", "size": 5}, {"id": "b0000000-0000-4000-8000-000000000007", "size": 7}], "floating_ips": []}}
else:
    s = json.load(open(state))
web = s["web"]
if what == "create":
    n = len(web["servers"]) + 20
    web["servers"].append({"id": "5e000000-0000-4000-8000-%012d" % n, "vcpus": 8, "ram": 8192, "created": now})
    web["volumes"].append({"id": "b0000000-0000-4000-8000-%012d" % n, "size": 50, "created": now[:-1] + ".000000"})
if what == "delete":
    d = next(x for x in web["servers"] if not x.get("deleted"))
    d.update(deleted=True, updated=now, terminated=now[:-1] + ".000000")
if what == "drop":
    s["app"]["volumes"].pop()
json.dump(s, open(state, "w"))
def project(p):
    live = [x for x in p["servers"] if not x.get("deleted")]
    return dict({a: b for a, b in p.items() if a != "rest"}, instances=len(live), cores=sum(x["vcpus"] for x in live), ram=sum(x["ram"] for x in live),
                gb=p["rest"] + sum(x["size"] for x in p["volumes"]), fips=len(p["floating_ips"]))
if what == "new":
    print(json.dumps({"projects": [{"id": "a-admin", "name": "admin"}] + [project(p) for p in s.values()]}))
else:
    print(json.dumps(project(s["app" if what == "drop" else "web"])))
PY
DATA=$(python3 -I "$WORK/cloud.py" "$WORK/cloud.json" new)
k create ns $NS >/dev/null
childjob() { # tenant name script: runs `kc` = kubectl on the child, in-cluster; prints its output
  local t=$1 n=$2
  k -n "$t" delete job "$n" --ignore-not-found --wait=true >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: $n, namespace: $t}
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
              kc() { kubectl --server=https://$t.$t.svc:443 --tls-server-name=$t.$t --certificate-authority=/kc/certificate-authority --client-certificate=/kc/client-certificate --client-key=/kc/client-key "\$@"; }
              $3
          volumeMounts: [{name: kc, mountPath: /kc, readOnly: true}, {name: seed, mountPath: /seed, readOnly: true}]
      volumes:
        - {name: kc, secret: {secretName: vc-$t}}
        - {name: seed, secret: {secretName: child-seed, optional: true}}
YAML
  k -n "$t" wait --for=condition=complete "job/$n" --timeout=300s >/dev/null || return 1
  k -n "$t" logs "job/$n"
}
for t in $TENANTS; do
  k create ns "$t" >/dev/null; k label ns "$t" krateo.io/tenant=true krateo.io/tenant-user="$t" >/dev/null
  h install "$t" vcluster --repo https://charts.loft.sh --version $VCLUSTER_VERSION -n "$t" --wait --timeout 10m >/dev/null || fail "vcluster $t"
  until_ok 60 k -n "$t" get secret "vc-$t" >/dev/null 2>&1 && pass "vcluster $t up" || { fail "vcluster kubeconfig $t"; exit 1; }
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
  } | k -n "$t" create secret generic child-seed --from-file=seed.yaml=/dev/stdin >/dev/null
  childjob "$t" seed 'kc apply -f /seed/seed.yaml && kc wait --for=condition=Established crd/openstacks.composition.krateo.io --timeout=60s && printf "apiVersion: composition.krateo.io/v0-1-0\nkind: Openstack\nmetadata: {name: os, namespace: openstack, labels: {krateo.io/composition-version: v0-1-0}}\nspec: {note: x}\n" | kc apply -f -' >/dev/null && pass "$t seeded" || { fail "seed $t"; exit 1; }
  k -n "$t" delete secret child-seed >/dev/null
  # The grant Kyverno would generate: `get` on this child's kubeconfig by name.
  k -n "$t" create role cuc-kubeconfig --verb=get --resource=secrets --resource-name="vc-$t" >/dev/null
  k -n "$t" create rolebinding cuc-kubeconfig --role=cuc-kubeconfig --serviceaccount=$NS:cmp-usage-collector >/dev/null
done
fakepod() { k -n "$1" get pods -l "vcluster.loft.sh/managed-by=$1" -o json | python3 -I -c 'import json,sys; print(next((p["status"].get("podIP","") for p in json.load(sys.stdin)["items"] if p["metadata"]["name"].startswith("fake-openstack") and any(c["type"]=="Ready" and c["status"]=="True" for c in p["status"].get("conditions",[]))),""))'; }
fake_ready() { [ -n "$(fakepod "$1")" ]; }
for t in $TENANTS; do until_ok 60 fake_ready "$t" && pass "stand-in OpenStack of $t ready" || { fail "stand-in OpenStack $t"; exit 1; }; done
IPA=$(fakepod alice) IPB=$(fakepod bob)
ctl() { docker exec "$NODE" curl -fsS -m 10 -X POST "http://$1:8081/$2" "${@:3}"; } # address, path
both() { local d; d=$(python3 -I "$WORK/cloud.py" "$WORK/cloud.json" "$1"); ctl "$IPA" project -d "$d" && ctl "$IPB" project -d "$d"; }

step "2. ClickHouse, showback $SHOWBACK_VERSION, the collector of this tree"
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
rm -rf "$WORK/chart"; cp -r "$ROOT/helm/cmp-usage-collector" "$WORK/chart"; sed -i 's/CHART_VERSION/0.0.0-cw/g' "$WORK/chart/Chart.yaml" "$WORK/chart/values.yaml"
keep_log() { k -n $NS logs deploy/cmp-usage-collector --tail=-1 >"$WORK/collector-$(date -u +%H%M%S).log" 2>/dev/null; }
new() { keep_log; h upgrade --install cmp-usage-collector "$WORK/chart" -n $NS --set showback.url=http://showback.$NS.svc:8080 --set collection.interval=${I}s --set collection.tick=5s --set reader.rotationPeriod=0s \
  --set integrity.enabled=false --set alert.enabled=false --set health.enabled=false --set rbac.secretAccess=none --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" "$@" --wait --timeout 5m >"$WORK/helm.txt" 2>&1 || { tail -5 "$WORK/helm.txt"; return 1; }; }
restart() { keep_log; local p; p=$(k -n $NS get pods -l app.kubernetes.io/name=cmp-usage-collector -o name | head -1); [ -n "$p" ] && k -n $NS delete "$p" >/dev/null && k -n $NS rollout status deploy/cmp-usage-collector --timeout=180s >/dev/null; }
status() { k get --raw "/api/v1/namespaces/$NS/services/cmp-usage-collector:8080/proxy/status"; }
st() { status 2>/dev/null | python3 -I -c 'import json,sys; i=[x for x in json.load(sys.stdin)["installs"] if x["tenant"]==sys.argv[1]]; v=i[0].get(sys.argv[2]) if i else None; print(json.dumps(v) if isinstance(v,(dict,list,bool)) else v)' "$1" "$2" 2>/dev/null; }
iso() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%SZ; }
at() { local n; n=$(date -u +%s); [ "$n" -ge "$1" ] || sleep $(($1 - n)); } # waits for a moment
now_window() { local n; n=$(date -u +%s); echo $((n - n % I)); }
complete() { [ "$(st "$1" complete)" = true ] && [ "$(st "$1" window)" = "$(iso "$2")" ]; } # tenant, window

T=showback.usage_records RT=showback.showback_records
PROJECT="tags['cmp.krateo.io/openstack-project']" FILLED="tags['cmp.krateo.io/filled']"
# The sums of a tenant per project, metric and window, from window $2 to $3; $4 limits them further.
sums() { CH "SELECT $PROJECT, metric, toUnixTimestamp(window_start), sum(quantity) FROM $T FINAL WHERE tenant='$1' AND toUnixTimestamp(window_start) BETWEEN $2 AND $3 AND ${4:-1} GROUP BY ALL ORDER BY ALL"; }
rows() { CH "SELECT count() FROM $T FINAL WHERE tenant='$1' AND toUnixTimestamp(window_start)=$2 AND ${3:-1}"; }
twins() { [ -n "$(sums bob "$1" "$2" "$3")" ] && diff <(sums alice "$1" "$2" "$3") <(sums bob "$1" "$2" "$3") >"$WORK/diff.txt"; } # from, to, which
cost() { CH "SELECT toUnixTimestamp(window_start), round(sum(cost),6) FROM $RT FINAL WHERE tenant='$1' AND toUnixTimestamp(window_start) BETWEEN $2 AND $3 AND $SERVERS GROUP BY ALL ORDER BY ALL"; }
same_cost() { [ "$(cost bob "$1" "$2" | wc -l)" = $((($2 - $1) / I + 1)) ] && [ "$(cost alice "$1" "$2")" = "$(cost bob "$1" "$2")" ]; }
marked() { [ "$(rows alice "$1" "$3")" -gt 0 ] && [ "$(rows alice "$1" "($3) AND $FILLED != '$2'")" = 0 ]; } # window, mark, which
none_marked() { [ "$(CH "SELECT count() FROM $T FINAL WHERE tenant='$1' AND mapContains(tags,'cmp.krateo.io/filled')")" = 0 ]; }
empty() { [ "$(rows alice "$1")" = 0 ]; }
changes() { [ "$(sums bob "$1" "$1" "metric='vcpu.used'")" != "" ] && [ "$(CH "SELECT uniqExact(q) FROM (SELECT sum(quantity) AS q FROM $T FINAL WHERE tenant='bob' AND metric='vcpu.used' AND toUnixTimestamp(window_start) BETWEEN $1 AND $2 GROUP BY window_start)")" = 3 ]; }
said() { [ "$(logs | grep -F "$1" | grep -c "\"$2\"")" -ge "$3" ]; } # marker, tenant, at least
planted() { CH "DROP TABLE IF EXISTS default.planted"; CH "CREATE TABLE default.planted AS showback.usage_records ENGINE=ReplacingMergeTree ORDER BY (org,tenant,blueprint,metric,resource_id,window_start,record_id)"; CH "INSERT INTO default.planted SELECT * FROM showback.usage_records FINAL"; T=default.planted; }
unplanted() { T=showback.usage_records; }

# One outage of alice. $1: fail or hang, $2: what else happens to both in the first window ("" or drop). Sets W0 to W4: W1 to W3 are without an answer.
outage() {
  W0=$(($(now_window) + I)); at $((W0 + 5)); until_ok 20 complete alice $W0; until_ok 10 complete bob $W0
  check "before: both customers measured in $(iso $W0)" twins $W0 $W0 1
  case $1 in fail) ctl "$IPA" 'fail?prefix=/&code=503' ;; hang) ctl "$IPA" 'hang?on=true' ;; esac
  W1=$((W0 + I)) W2=$((W0 + 2 * I)) W3=$((W0 + 3 * I)) W4=$((W0 + 4 * I))
  at $((W1 + 5)); check "first window of the outage: bob is measured in time" until_ok 15 complete bob $W1
  both create; [ -z "$2" ] || both "$2"
  at $((W2 + 5)); check "second window: bob is measured in time" until_ok 15 complete bob $W2
  check "collector restarted in the middle of it" restart
  check "and bob is measured again" until_ok 10 complete bob $W2 # a new process reads the window once more
  both delete
  at $((W3 + 5)); check "third window: bob is measured in time" until_ok 15 complete bob $W3
  check "control: alice has nothing in the three windows" eval "empty $W1 && empty $W2 && empty $W3"
  check "control: the outage lasted to the end of the third window" test "$(now_window)" = $W3
  at $((W4 + 2)); case $1 in fail) ctl "$IPA" 'fail?prefix=/&code=0' ;; hang) ctl "$IPA" 'hang?on=false' ;; esac
  at $((W4 + 5)); check "alice answers again and is measured" until_ok 30 complete alice $W4
  until_ok 10 complete bob $W4
}

check "the collector installed" new --set collection.fillMaxAge=0s

step "3. the update alone: the tag that comes with it costs nothing"
# Filling is on by default, so every project's record gets the tag cmp.krateo.io/project-row. Same figures, same records, same cost.
own_rows() { rows alice "$1" "tags['cmp.krateo.io/project-row']='true'"; }
each_cost() { CH "SELECT resource_id, metric, quantity, round(cost,6), rated FROM $RT FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$1 ORDER BY ALL"; }
costs_as() { [ "$(each_cost "$1" | wc -l)" = 15 ] && [ "$(each_cost "$1")" = "$(each_cost "$2")" ]; } # three projects, five metrics
U0=$(($(now_window) + I)); at $((U0 + 5)); until_ok 40 complete alice $U0; check "control: no such tag with filling off" test "$(own_rows $U0)" = 0
check "the default: filling on" new
U1=$((U0 + I)); at $((U1 + 5)); until_ok 20 complete alice $U1; check "every record of a project carries the tag" test "$(own_rows $U1)" = 15
check "showback $SHOWBACK_VERSION: every record costs what it cost without the tag" costs_as $U1 $U0
check "control: it costs something" test "$(CH "SELECT sum(cost) > 0 FROM $RT FINAL WHERE tenant='alice' AND toUnixTimestamp(window_start)=$U1")" = 1
CH "DROP TABLE IF EXISTS default.rated"; CH "CREATE TABLE default.rated ENGINE=ReplacingMergeTree ORDER BY record_id AS SELECT * FROM showback.showback_records FINAL"
RT=default.rated; CH "ALTER TABLE default.rated UPDATE cost = 0 WHERE tenant='alice' AND metric='vcpu.used' AND toUnixTimestamp(window_start)=$U1 SETTINGS mutations_sync=2"
plant "one record with the tag without a price" costs_as $U1 $U0; RT=showback.showback_records
check "filling off again" new --set collection.fillMaxAge=0s

step "3b. the control: without filling, the windows stay empty"
W0=$(($(now_window) + I)); at $((W0 + 5)); until_ok 40 complete alice $W0; until_ok 20 complete bob $W0; check "both customers measured" twins $W0 $W0 1
planted; CH "INSERT INTO default.planted SELECT * REPLACE('x' AS record_id, 0.0009765625 AS quantity) FROM default.planted WHERE tenant='alice' AND metric='vcpu.used' AND toUnixTimestamp(window_start)=$W0 LIMIT 1"
plant "a sum that is off by 1/1024" twins $W0 $W0 1; unplanted
outage fail ""
plant "three windows that are not filled" twins $W0 $W4 1
plant "the mark on windows that are not filled" marked $W2 complete 1
check "control: bob's figures changed twice in that time" changes $W0 $W4
plant "control of the control: a time without a change" changes $W0 $W0
cat "$WORK/diff.txt" | head -5

step "4. an OpenStack that refuses, one record per project"
check "filling switched on" new
outage fail drop
until_ok 10 marked $W3 complete "metric='vcpu.used'"; until_ok 10 marked $W3 minimum "metric='storage.used'"
# Servers leave a trace when they are deleted, volumes and addresses don't. So only servers can be proven in full; of the rest, what is
# still there now and was there then is recorded, as the least that is certain.
SERVERS="metric IN ('instances.count','vcpu.used','ram.used')" REST="metric IN ('storage.used','floating_ips.count')"
for w in $W1 $W2 $W3; do
  check "$(iso $w): servers filled in full, and every record says so" marked $w complete "$SERVERS"
  check "$(iso $w): volumes and addresses marked as the least that is certain" marked $w minimum "$REST"
done
check "every window as the customer that was never cut off: servers" twins $W0 $W4 "$SERVERS"
check "the window after the outage: everything" twins $W4 $W4 1
check "control: bob's figures changed twice in that time" changes $W0 $W4
at_most() { # volumes and addresses of both, side by side: three projects, two metrics, three windows
  local q="SELECT $PROJECT AS p, metric, window_start, sum(quantity) AS q FROM $T FINAL WHERE $REST AND toUnixTimestamp(window_start) BETWEEN $W1 AND $W3"
  [ "$(CH "SELECT countIf(a.q > b.q OR (b.q > 0 AND a.q = 0)), count() FROM ($q AND tenant='alice' GROUP BY ALL) AS a JOIN ($q AND tenant='bob' GROUP BY ALL) AS b USING (p, metric, window_start) FORMAT CSV")" = "0,18" ]
}
check "the least that is certain is never more than it was, and not nothing" at_most
planted; CH "INSERT INTO default.planted SELECT * REPLACE('x' AS record_id, 100 AS quantity) FROM default.planted WHERE tenant='alice' AND metric='storage.used' AND $PROJECT='app' AND toUnixTimestamp(window_start)=$W2 LIMIT 1"
plant "more storage than there was" at_most; unplanted
planted; CH "ALTER TABLE default.planted DELETE WHERE tenant='alice' AND toUnixTimestamp(window_start)=$W2 SETTINGS mutations_sync=2"
plant "one window missing" twins $W0 $W4 "$SERVERS"; unplanted
planted; CH "ALTER TABLE default.planted UPDATE tags = mapFilter((k,v) -> k!='cmp.krateo.io/filled', tags) WHERE tenant='alice' AND metric='ram.used' SETTINGS mutations_sync=2"
plant "one metric without the mark" marked $W2 complete "$SERVERS"; unplanted
check "bob has no filled window" none_marked bob
plant "alice has none" none_marked alice
check "the log names the windows without an answer" said cmp.usage.window_missed alice 3
plant "a line about bob" said cmp.usage.window_missed bob 1
check "the log names the least that is certain" said "cmp.usage.window_gap how=minimum" alice 1
check "/status: nothing left open" test "$(st alice windowsOpen)" = 0
reasons() { childjob alice events 'kc -n openstack get events --field-selector involvedObject.name=os -o jsonpath={.items[*].reason}'; }
has_event() { grep -qw "$1" <<<"$EVENTS"; }
EVENTS=$(reasons); echo "events: $EVENTS"; check "the customer's own OpenStack object says it" has_event UsageGap

step "5. an OpenStack that hangs, one record per resource"
check "records per resource" new --set collection.resourceRecords.enabled=true
outage hang ""
until_ok 10 marked $W3 complete "metric='vcpu.used'"; until_ok 10 marked $W3 minimum "metric='storage.used'"
for w in $W1 $W2 $W3; do
  check "$(iso $w): servers filled in full, and every record says so" marked $w complete "$SERVERS"
  check "$(iso $w): volumes and addresses marked as the least that is certain" marked $w minimum "$REST"
done
check "every window as the customer that was never cut off: servers" twins $W0 $W4 "$SERVERS"
check "the least that is certain is never more than it was, and not nothing" at_most
check "control: bob's figures changed twice in that time" changes $W0 $W4
check "and the servers cost the same, window by window" same_cost $W0 $W4
RT=default.rated; CH "DROP TABLE IF EXISTS default.rated"; CH "CREATE TABLE default.rated ENGINE=ReplacingMergeTree ORDER BY record_id AS SELECT * FROM showback.showback_records FINAL"
check "control: the copy of the rated records costs the same" same_cost $W0 $W4
CH "INSERT INTO default.rated SELECT * REPLACE('x' AS record_id) FROM default.rated WHERE tenant='alice' AND metric='vcpu.used' AND cost > 0 AND toUnixTimestamp(window_start)=$W2 LIMIT 1"
plant "one filled record rated twice" same_cost $W0 $W4; RT=showback.showback_records

step "6. a project that is deleted is not an outage"
ctl "$IPA" 'remove?id=a2000000000000000000000000000002'
W5=$(($(now_window) + I)); at $((W5 + 5)); until_ok 20 complete alice $W5; until_ok 10 complete bob $W5
ended() { [ "$(CH "SELECT count(), sum(quantity), uniqExact(metric) FROM $T FINAL WHERE tenant='$1' AND resource_id='a2000000000000000000000000000002' AND tags['cmp.krateo.io/ended']='true' FORMAT CSV")" = "5,0,5" ]; }
until_ok 10 ended alice; check "one last record per metric says that it is gone, with a zero" ended alice
plant "the project that is still there" ended bob
check "and nothing is said of any other project" test "$(CH "SELECT uniqExact(tenant, resource_id) FROM $T FINAL WHERE tags['cmp.krateo.io/ended']='true'")" = 1

echo; echo "RESULT pass=$PASS fail=$FAIL"; [ "$FAIL" = 0 ]
