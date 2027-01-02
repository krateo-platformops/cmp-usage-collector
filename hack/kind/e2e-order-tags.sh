#!/usr/bin/env bash
# Tags of an order on its costs, on disposable kind clusters: one is the platform (the released showback, the child reader from this
# tree's chart), two are the children of two customers who use the same tag key with different values.
#
# Every check is a function that is seen FAILING first, on a planted fault, and only then used ("plant"). External resources are rated by
# the whole hour, so the script waits for the end of an hour: 40 to 100 minutes, depending on when it starts.
#
# Usage: IMAGE=<collector image built from this tree> [SHOWBACK_VERSION=0.13.3] bash hack/kind/e2e-order-tags.sh
# A showback before 0.17.0 takes no tags on ledger entries: then the script requires that none are sent and nothing else changes.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$HERE/../.." && pwd)
WORK=${WORK:-$ROOT/hack/.work/order-tags}; mkdir -p "$WORK"
IMAGE=${IMAGE:?the image of this tree, e.g. cmp-usage-collector:rr}
FROM_VERSION=${FROM_VERSION:-0.15.0} SHOWBACK_VERSION=${SHOWBACK_VERSION:-0.18.1}
KINDNODE=${KINDNODE:-mirror.gcr.io/kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5}
PAUSE=registry.k8s.io/pause:3.10@sha256:ee6521f290b2168b6e0935a181d4cff9be1ac3f505666ef0e3c98fae8199917a
NODE_SETUP=${NODE_SETUP:-} # a command that gets each new cluster's name, for a machine that cannot reach every registry
P=cmpuc-tags NS=krateo-system I=120
PASS=0 FAIL=0
pass() { PASS=$((PASS + 1)); echo "PASS  $*"; }
fail() { FAIL=$((FAIL + 1)); echo "FAIL  $*"; }
step() { echo; echo "== $* ($(date -u +%H:%M:%S))"; }
check() { local t=$1; shift; if "$@"; then pass "$t"; else fail "$t"; fi; }
plant() { local t=$1; shift; if "$@"; then fail "plant not caught: $t"; else pass "plant caught: $t"; fi; }
on() { local c=$1; shift; kubectl --kubeconfig "$WORK/$c.kubeconfig" "$@"; } # on <cluster>: the platform, alice or bob
k() { on $P "$@"; }
h() { helm --kubeconfig "$WORK/$P.kubeconfig" "$@"; }
CH() { k -n $NS exec deploy/clickhouse -- clickhouse-client -q "$1"; }
until_ok() { local n=$1; shift; for _ in $(seq 1 "$n"); do "$@" && return 0; sleep 3; done; return 1; } # n x 3 s
cleanup() {
  k -n $NS logs deploy/cmp-usage-collector-child-reader --tail=-1 >"$WORK/reader.log" 2>&1; k get pods -A >"$WORK/pods.txt" 2>&1
  for c in $P alice bob; do
    [ "${KEEP:-0}" = 1 ] || kind delete cluster --name "$c" --kubeconfig "$WORK/$c.kubeconfig" >/dev/null 2>&1
    rm -f "${WORK:?}/${c:?}.kubeconfig"
  done
}
for c in $P alice bob; do kind get clusters 2>/dev/null | grep -qx "$c" && { echo "cluster $c already exists and is not ours: not touching it"; exit 1; }; done
trap cleanup EXIT
LEDGER_TAGS=1; [ "$(printf '%s\n0.17.0\n' "$SHOWBACK_VERSION" | sort -V | head -1)" = 0.17.0 ] || LEDGER_TAGS=0

step "0. three clusters, image"
for c in $P alice bob; do kind create cluster --name "$c" --image "$KINDNODE" --kubeconfig "$WORK/$c.kubeconfig" --wait 180s >/dev/null 2>&1 || { fail "kind create $c"; exit 1; }; done
if [ -n "$NODE_SETUP" ]; then for c in $P alice bob; do $NODE_SETUP "$c" && pass "$c: nodes set up" || { fail "$c: node setup"; exit 1; }; done; fi
kind load docker-image "$IMAGE" --name $P >/dev/null 2>&1 && pass "clusters up, image of this tree loaded" || { fail "kind load"; exit 1; }

step "1. the customers' platforms: orders with a program, a Service (the external resource) and labels"
crd() { # cluster kind plural version
  on "$1" apply -f - >/dev/null <<YAML
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: $3.composition.krateo.io}
spec:
  group: composition.krateo.io
  scope: Namespaced
  names: {kind: $2, plural: $3}
  versions: [{name: $4, served: true, storage: true, subresources: {status: {}}, schema: {openAPIV3Schema: {type: object, x-kubernetes-preserve-unknown-fields: true}}}]
YAML
  on "$1" wait --for=condition=Established "crd/$3.composition.krateo.io" --timeout=60s >/dev/null
}
order() { # cluster name labels(yaml flow map)
  printf 'apiVersion: composition.krateo.io/v1-0-0\nkind: WebApp\nmetadata: {name: %s, namespace: apps, labels: %s}\nspec: {}\n' "$2" "$3" | on "$1" apply -f - >/dev/null
  local id; id=$(on "$1" -n apps get webapps.composition.krateo.io "$2" -o jsonpath='{.metadata.uid}')
  on "$1" apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $2, namespace: apps, labels: {krateo.io/composition-id: $id}}
spec: {containers: [{name: main, image: "$PAUSE", resources: {requests: {cpu: 100m, memory: 64Mi}}}]}
---
apiVersion: v1
kind: Service
metadata: {name: $2, namespace: apps, labels: {krateo.io/composition-id: $id, metered: "yes"}}
spec: {ports: [{port: 80}]}
YAML
  echo "$id"
}
for c in alice bob; do crd $c WebApp webapps v1-0-0; on $c create ns apps >/dev/null; until_ok 20 on $c -n apps get serviceaccount default >/dev/null 2>&1; done
# What must never become a tag: a key that is not on the list, a reserved key, an empty value.
A1=$(order alice a1 '{cost-center: A, not-listed: stays-here, composition_id: spoof, basis: free, owner: ""}')
A2=$(order alice a2 '{cost-center: B, owner: ada}')
A3=$(order alice a3 '{not-listed: stays-here}')
# b1 has every form a label may have, and one tag more than an order may: the longest key and value, all allowed characters, a number.
XK=$(printf 'k%.0s' $(seq 63)) XV=$(printf 'v%.0s' $(seq 63)) XL="" XKEYS=""
for i in $(seq -w 5 17); do XL="$XL, x$i: v$i" XKEYS="$XKEYS x$i"; done
B1=$(order bob b1 "{cost-center: Z, $XK: $XV, A.b_c-9: Z.y_x-0, \"9\": \"0\"$XL}")
on alice apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: loose, namespace: apps, labels: {cost-center: A}} # in no order
spec: {containers: [{name: main, image: "$PAUSE", resources: {requests: {cpu: 100m, memory: 64Mi}}}]}
YAML
# Every program of an order runs the pinned image, wherever the node has it from.
runs() { local ids; ids=$(on "$1" -n apps get pods -o jsonpath='{range .items[*]}{.status.containerStatuses[0].imageID}{"\n"}{end}'); [ -n "$ids" ] && ! grep -v "@$2\$" <<<"$ids"; }
for c in alice bob; do
  on $c -n apps wait --for=condition=Ready pod --all --timeout=180s >/dev/null && pass "$c: orders running" || { fail "$c: pods"; exit 1; }
  runs $c "${PAUSE#*@}" && pass "$c: with the pinned image" || { fail "$c: another image"; exit 1; }
  plant "$c: another digest" runs $c "sha256:$(printf '0%.0s' $(seq 64))"
  on $c -n kube-system create serviceaccount showback-reader >/dev/null
  on $c create clusterrole showback-reader --verb=get,list,watch --resource=pods,persistentvolumeclaims,namespaces,services,webapps.composition.krateo.io >/dev/null
  on $c create clusterrolebinding showback-reader --clusterrole=showback-reader --serviceaccount=kube-system:showback-reader >/dev/null
done

step "2. the platform: ClickHouse, showback $SHOWBACK_VERSION, prices, the customers' compositions and the one list of keys"
k create ns $NS >/dev/null; k create ns krateo-blueprint-records >/dev/null
k -n krateo-blueprint-records create configmap blueprint-record-web-app --from-literal=chart.url=oci://registry.example/charts/web-app --from-literal=approved.digest="sha256:$(printf 'a%.0s' $(seq 64))" >/dev/null
make_list() { k -n $NS create configmap tag-keys --from-literal=keys="cost-center, owner composition_id basis $XK A.b_c-9 9$XKEYS" >/dev/null; }
make_list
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
k -n $NS rollout status deploy/clickhouse --timeout=600s >/dev/null; until_ok 60 CH 'SELECT 1' >/dev/null 2>&1 && pass "clickhouse up" || fail "clickhouse"
# Its compositionShowback part is off by default: it brings the kind MeterDefinition and makes hourly rows out of ledger entries.
h install showback oci://ghcr.io/krateo-platformops/charts/showback --version "$SHOWBACK_VERSION" -n $NS --set clickhouse.address=clickhouse.$NS.svc:9000 \
  --set compositionShowback.enabled=true --set compositionShowback.alert.enabled=false \
  --set-json 'auth.writers=[{"user":"system:serviceaccount:'$NS':cmp-usage-collector-child-reader","sources":["host-meter","ledger-reader"]}]' --wait --timeout 10m >"$WORK/showback.txt" 2>&1 \
  && pass "showback $SHOWBACK_VERSION up" || { fail "showback"; tail -5 "$WORK/showback.txt"; exit 1; }
derives() { [ "$(k -n $NS get deploy showback -o jsonpath="{.spec.template.spec.containers[0].env[?(@.name=='$1')].value}")" = true ]; }
check "showback makes hourly rows out of ledger entries (compositionShowback.enabled)" derives DERIVE_ENABLED
plant "a switch that showback does not have" derives DERIVE_NOTHING
PRICES="('compute.cpu',0.1),('compute.memory',0.01),('demo.service',0.5)"
CH "INSERT INTO showback.price_list (price_list_id,blueprint,metric,unit,unit_price,valid_from) SELECT 'p','*',p.1,'u',p.2,'2020-01-01 00:00:00' FROM (SELECT arrayJoin([$PRICES]) AS p)" && pass "prices loaded" || fail "prices"
k apply -f - >/dev/null <<'YAML' && pass "definition of the external resource" || fail "MeterDefinition"
apiVersion: showback.krateo.io/v1alpha1
kind: MeterDefinition
metadata: {name: demo-service}
spec:
  metric: demo.service
  unit: service
  match: {resource: {group: "", kind: Service}, where: [{path: metadata.labels.metered, equals: "yes"}]}
  quantity: {value: 1}
YAML
crd $P SelfserviceKrateo selfservicekrateoes v0-2-1
for c in alice bob; do
  k create ns tenant-$c >/dev/null; k label ns tenant-$c krateo.io/tenant-user=$c krateo.io/tenant=true >/dev/null
  # The kubeconfig of the read-only identity: assembled in memory, never on disk.
  k -n tenant-$c create secret generic $c-reader --from-file=kubeconfig=<(cat <<YAML
apiVersion: v1
kind: Config
clusters: [{name: child, cluster: {server: "https://$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' $c-control-plane):6443", certificate-authority-data: "$(on $c config view --minify --raw -o jsonpath='{.clusters[0].cluster.certificate-authority-data}')"}}]
users: [{name: r, user: {token: "$(on $c -n kube-system create token showback-reader --duration=8h)"}}]
contexts: [{name: child, context: {cluster: child, user: r}}]
current-context: child
YAML
) >/dev/null
  k -n tenant-$c create role reader-secret --verb=get --resource=secrets --resource-name=$c-reader >/dev/null
  k -n tenant-$c create rolebinding reader-secret --role=reader-secret --serviceaccount=$NS:cmp-usage-collector-child-reader >/dev/null
  # The customer's platform itself has a label too: its own costs belong to no order.
  printf 'apiVersion: composition.krateo.io/v0-2-1\nkind: SelfserviceKrateo\nmetadata: {name: %s, namespace: tenant-%s, labels: {cost-center: PLATFORM}}\nspec: {}\n' $c $c | k apply -f - >/dev/null
  k -n tenant-$c patch selfservicekrateoes.composition.krateo.io $c --subresource=status --type=merge -p '{"status":{"childAccess":{"version":"v1","secretRef":{"name":"'$c'-reader","key":"kubeconfig"},"identity":"showback-reader"}}}' >/dev/null
done

rm -rf "${WORK:?}/chart"; cp -r "$ROOT/helm/cmp-usage-collector" "$WORK/chart"; sed -i 's/CHART_VERSION/0.0.0-rr/g' "$WORK/chart/Chart.yaml" "$WORK/chart/values.yaml"
COMMON=(--set showback.url=http://showback.$NS.svc:8080 --set collector.enabled=false --set childReader.enabled=true --set childReader.interval=${I}s --set childReader.poll=10s
  --set childReader.jitter=1s --set childReader.refresh=10s --set childReader.grace=20s --set childReader.secretAccess=none --set integrity.enabled=false --set alert.enabled=false --set health.enabled=false)
old() { h upgrade --install cmp-usage-collector oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector --version "$FROM_VERSION" -n $NS "${COMMON[@]}" --wait --timeout 5m >"$WORK/helm.txt" 2>&1 || { tail -5 "$WORK/helm.txt"; return 1; }; }
new() { h upgrade --install cmp-usage-collector "$WORK/chart" -n $NS "${COMMON[@]}" --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" "$@" --wait --timeout 5m >"$WORK/helm.txt" 2>&1 || { tail -5 "$WORK/helm.txt"; return 1; }; }
ON=(--set childReader.orderTags.enabled=true --set collection.resourceRecords.publishedTagKeys.namespace=$NS --set collection.resourceRecords.publishedTagKeys.name=tag-keys)
can() { [ "$(k auth can-i "$@" --as=system:serviceaccount:$NS:cmp-usage-collector-child-reader 2>/dev/null)" = yes ]; }

U=showback.usage_records
now_window() { local n; n=$(date -u +%s); echo $((n - n % I)); }
rows() { CH "SELECT count() FROM $U FINAL WHERE source='host-meter' AND toUnixTimestamp(window_start)=$1 AND (${2:-1})"; }
both_sent() { [ "$(rows "$1" "tenant='alice'")" -gt 0 ] && [ "$(rows "$1" "tenant='bob'")" -gt 0 ]; }
# The next whole window, once it is written; not one that starts while the pods may still be changing places.
next_full() { local w=$(($(date -u +%s) + 30)); w=$((w - w % I + I)); until_ok 120 both_sent $w || return 1; echo $w; }
# Who has which tag in a window: tenant, order, cost-center, owner. "-" is no such key.
TAGS="if(mapContains(tags,'cost-center'),tags['cost-center'],'-'), if(mapContains(tags,'owner'),tags['owner'],'-')"
NAMES="multiIf(composition_id='$A1','a1',composition_id='$A2','a2',composition_id='$A3','a3',composition_id='$B1','b1',composition_id='','none','platform')"
who() { CH "SELECT DISTINCT tenant, $NAMES AS o, $TAGS FROM $U FINAL WHERE source='host-meter' AND toUnixTimestamp(window_start)=$1 ORDER BY 1,2,3,4 FORMAT TSV"; }
same_as() { diff - <(printf '%b' "$1") >"$WORK/diff.txt" 2>&1 || { head -12 "$WORK/diff.txt"; return 1; }; }
window_is() { who "$1" | same_as "$2"; }
NONE='alice\ta1\t-\t-\nalice\ta2\t-\t-\nalice\ta3\t-\t-\nalice\tnone\t-\t-\nalice\tplatform\t-\t-\nbob\tb1\t-\t-\nbob\tplatform\t-\t-\n'
FIRST='alice\ta1\tA\t-\nalice\ta2\tB\tada\nalice\ta3\t-\t-\nalice\tnone\t-\t-\nalice\tplatform\t-\t-\nbob\tb1\tZ\t-\nbob\tplatform\t-\t-\n'
LATER='alice\ta1\tC\t-\nalice\ta2\t-\tada\nalice\ta3\t-\t-\nalice\tnone\t-\t-\nalice\tplatform\t-\t-\nbob\tb1\tZ\t-\nbob\tplatform\t-\t-\n'
# No row of a window carries a key that is not a tag, or a platform key with the customer's value.
clean_rows() { [ "$(rows "$1" "mapContains(tags,'not-listed') OR tags['composition_id']='spoof' OR tags['basis']='free' OR has(mapValues(tags),'PLATFORM') OR has(mapValues(tags),'')")" = 0 ]; }
# cpu of a window per tenant: what has the tag and what has not is together what the reader observed in the cluster, whatever the order.
sums_add_up() { [ "$(CH "SELECT count() FROM (SELECT tenant, sumIf(quantity, tags['cost-center']!='')+sumIf(quantity, tags['cost-center']='') AS q FROM $U FINAL WHERE source='host-meter' AND metric='compute.cpu' AND toUnixTimestamp(window_start)=$1 GROUP BY tenant) AS a
  JOIN (SELECT tenant, sum(quantity) AS o FROM showback.usage_observed FINAL WHERE feed='compute' AND metric='compute.cpu' AND toUnixTimestamp(window_start)=$1 GROUP BY tenant) AS b USING tenant WHERE abs(q-o) < 1e-6 AND q > 0")" = 2 ]; }
planted() { CH "DROP TABLE IF EXISTS default.planted"; CH "CREATE TABLE default.planted AS showback.usage_records"; CH "INSERT INTO default.planted SELECT * $2 FROM showback.usage_records FINAL WHERE toUnixTimestamp(window_start)=$1 ${3:-}"; U=default.planted; }
unplanted() { U=showback.usage_records; }
# The ledger: entries that were ever posted, and what the open ones of the orders say.
entries() { CH "SELECT count() FROM showback.resource_revisions FINAL"; }
ledger_is() { CH "SELECT DISTINCT tenant, $NAMES AS o, $TAGS FROM (SELECT tenant, composition_id, t AS tags FROM (SELECT tenant, composition_id, argMax(tags, revision_start) AS t FROM showback.resource_revisions FINAL GROUP BY tenant, composition_id, resource_id, metric)) ORDER BY 1,2,3,4 FORMAT TSV" | same_as "${1/alice\\tnone\\t-\\t-\\n/}"; }
# b1: 16 tags, unchanged, the seventeenth left out; $1 is the value of the longest key.
X16="tags['$XK']='VALUE' AND tags['A.b_c-9']='Z.y_x-0' AND tags['9']='0' AND tags['x16']='v16' AND NOT mapContains(tags,'x17')"
forms_on_compute() { [ "$(rows "$1" "composition_id='$B1'")" -gt 0 ] && [ "$(rows "$1" "composition_id='$B1' AND NOT (${X16/VALUE/$2})")" = 0 ]; }
forms_on_ledger() { [ "$(CH "SELECT countIf(length(tags)=16 AND ${X16/VALUE/$1}), count() FROM (SELECT t AS tags FROM (SELECT argMax(tags, revision_start) AS t FROM showback.resource_revisions FINAL WHERE composition_id='$B1' GROUP BY resource_id, metric)) FORMAT TSV")" = "$(printf '2\t2')" ]; }
# The most entries that b1 or its Service ever had.
most_entries() { CH "SELECT max(n) FROM (SELECT count() AS n FROM showback.resource_revisions FINAL WHERE composition_id='$B1' GROUP BY resource_id, metric)"; }
# No entry ever written to the ledger has a key that is not on the list. $1: the planted tags, "tags" for none.
clean_entries() { [ "$(CH "SELECT count() > 0 AND countIf(arrayExists(k -> NOT (k IN ('cost-center','owner','$XK','A.b_c-9','9') OR match(k,'^x[01][0-9]\$')), mapKeys(t))) = 0 FROM (SELECT $1 AS t FROM showback.resource_revisions FINAL)")" = 1 ]; }
feeds_ok() { [ "$(CH "SELECT count() FROM showback.feed_state FINAL WHERE feed='external' AND status='ok' AND last_observed_at > now() - 60")" = 2 ]; }
reader_says() { k -n $NS logs deploy/cmp-usage-collector-child-reader --tail=-1 | grep -c "$1" >/dev/null; }

step "3. off (the default)"
check "collector $FROM_VERSION installed" old
W=$(next_full); check "$FROM_VERSION records a window without tags of orders" window_is "$W" "$NONE"
check "updated to this tree, setting off" new
plant "may read the list while off" can get configmap/tag-keys -n $NS
W0=$(next_full); check "off: no record has a tag of an order" window_is "$W0" "$NONE"
N0=$(rows "$W0"); E0=$(entries); echo "rows of a window: $N0, ledger entries: $E0"

step "4. on"
# An hour is rated as a whole: everything below, up to the change of the labels, must fit into one.
M=$((10#$(date -u +%M))); [ $M -le 38 ] || { echo "waiting for the next hour"; sleep $(((61 - M) * 60)); }
HOUR=$(($(date -u +%s) / 3600 * 3600))
check "switched on" new "${ON[@]}"
check "may read the one ConfigMap" can get configmap/tag-keys -n $NS
plant "may list ConfigMaps there" can list configmaps -n $NS
plant "may read another one" can get configmap/other -n $NS
W1=$(next_full)
check "each order has its own tags; two customers, the same key, each with the own value; the platform and what is in no order have none" window_is "$W1" "$FIRST"
check "no other key, no reserved key from a label" clean_rows "$W1"
check "every form of a tag arrives unchanged, 16 of them" forms_on_compute "$W1" "$XV"
plant "a shortened value" forms_on_compute "$W1" "${XV%v}"
check "the reader says that a tag is left out" reader_says "tags of orders that are not sent"
check "as many rows as before" test "$(rows "$W1")" = "$N0"
check "the usage with and without a tag adds up to what was observed" sums_add_up "$W1"
planted "$W1" "REPLACE(if(tenant='alice' AND composition_id='$A3', mapConcat(tags, map('cost-center','Z')), tags) AS tags)"; plant "the other customer's value on an order" window_is "$W1" "$FIRST"
planted "$W1" "REPLACE(mapConcat(tags, map('not-listed','x')) AS tags)"; plant "a key that is not on the list" clean_rows "$W1"
planted "$W1" "" "AND NOT (tenant='alice' AND composition_id='$A3')"; plant "the order without the tag missing from the sum" sums_add_up "$W1"
unplanted
if [ $LEDGER_TAGS = 1 ]; then
  check "the ledger entries of each order have its tags" until_ok 20 ledger_is "$FIRST"
  plant "ledger entries without tags" ledger_is "$NONE"
  check "and no other label of an order" clean_entries tags; plant "a label that is not on the list on the entries" clean_entries "mapConcat(tags, map('not-listed','x'))"
  # a1, a2 and b1 got tags: the order and its Service, one new entry each.
  check "one new entry for each that got a tag, no more" test "$(entries)" = $((E0 + 6))
else
  check "showback $SHOWBACK_VERSION takes no tags on entries: the reader says so" reader_says "sent without the tags of the order"
  check "and posts no entry for it" test "$(entries)" = "$E0"
fi
check "the feeds of external resources are alive" feeds_ok
E1=$(entries); k -n $NS rollout restart deploy/cmp-usage-collector-child-reader >/dev/null; k -n $NS rollout status deploy/cmp-usage-collector-child-reader --timeout=180s >/dev/null
W2=$(next_full); check "after a restart of the reader: the same tags" window_is "$W2" "$FIRST"; check "and no new entry" test "$(entries)" = "$E1"
if [ $LEDGER_TAGS = 1 ]; then # many readings (every 10 s) later
  check "every form of a tag came back from showback as it was sent" forms_on_ledger "$XV"; plant "a shortened value on an entry" forms_on_ledger "${XV%v}"
  check "and made one new entry, not one at every reading" test "$(most_entries)" = 2
else check "no entry but the first" test "$(most_entries)" = 1; fi

step "5. in the same hour: a1 goes from A to C, a2 loses its cost-center"
middle() { local s=$(($(date -u +%s) % I)); [ $s -ge 40 ] && [ $s -le 60 ]; }
until_ok 60 middle; WC=$(now_window)
on alice -n apps label webapps.composition.krateo.io a1 cost-center=C --overwrite >/dev/null; on alice -n apps label webapps.composition.krateo.io a2 cost-center- >/dev/null
until_ok 120 both_sent $((WC + I))
check "the window of the change keeps the tags it began with" window_is $WC "$FIRST"
check "the next window has the new ones, and no cost-center where it was removed" window_is $((WC + I)) "$LATER"
plant "the old tags after the change" window_is $((WC + I)) "$FIRST"
if [ $LEDGER_TAGS = 1 ]; then
  check "the ledger follows" ledger_is "$LATER"; check "one new entry for each that changed" test "$(entries)" = $((E1 + 4))
else check "no entry for a change of tags" test "$(entries)" = "$E1"; fi
check "all of this was in one hour" test $(($(date -u +%s) / 3600 * 3600)) = "$HOUR"

step "6. the hour of the external resources"
derived() { [ "$(CH "SELECT count() FROM $U FINAL WHERE source='ledger' AND metric='demo.service' AND toUnixTimestamp(window_start)=$HOUR")" = 4 ]; }
# Entries without an hourly row are showback's side, not the reader's. Before the hour has ended that is how it must be.
only_entries() { [ "$(CH "SELECT (SELECT count() FROM showback.resource_revisions FINAL WHERE metric='demo.service') > 0 AND (SELECT count() FROM $U FINAL WHERE source='ledger' AND metric='demo.service' AND toUnixTimestamp(window_start)=$HOUR) = 0")" = 1 ]; }
plant "no hourly row, though the ledger has entries" eval '! only_entries'
echo "waiting for the end of the hour and the next derivation"; until_ok 1500 derived
only_entries && fail "the ledger has the entries, showback made no hourly row of them: is its compositionShowback.enabled on (DERIVE_ENABLED)?"
check "one row for each of the four Services in the hour" derived
hour_is() { CH "SELECT $NAMES AS o, $TAGS, quantity > 0 FROM $U FINAL WHERE source='ledger' AND metric='demo.service' AND toUnixTimestamp(window_start)=$HOUR ORDER BY 1 FORMAT TSV" | same_as "$1"; }
LAST='a1\tC\t-\t1\na2\t-\tada\t1\na3\t-\t-\t1\nb1\tZ\t-\t1\n'; [ $LEDGER_TAGS = 1 ] || LAST='a1\t-\t-\t1\na2\t-\t-\t1\na3\t-\t-\t1\nb1\t-\t-\t1\n'
check "the whole hour has the last tags (a showback that takes none: no tags)" hour_is "$LAST"
plant "the hour with the first tags" hour_is 'a1\tA\t-\t1\na2\tB\tada\t1\na3\t-\t-\t1\nb1\tZ\t-\t1\n'
if [ $LEDGER_TAGS = 1 ]; then
  for v in daily daily_by_tag daily_by_tags; do CH "SYSTEM REFRESH VIEW showback.mv_showback_$v"; CH "SYSTEM WAIT VIEW showback.mv_showback_$v"; done
  D0=$(date -u -d '-3 days' +%F) D1=$(date -u -d '+2 days' +%F)
  api() { k get --raw "/api/v1/namespaces/$NS/services/showback:8080/proxy/v1/showback?tenant=$1&from=$D0&to=$D1&granularity=daily${2:-}"; }
  for c in alice bob; do api $c >"$WORK/$c-total.json"; api $c "&tagKey=cost-center" >"$WORK/$c-by-tag.json"; done
  cat >"$WORK/report.py" <<'PY'
import json, sys
d, fault = sys.argv[1:]
load = lambda n: json.load(open(f"{d}/{n}.json"))["items"]
ok = True
for who, values in (("alice", {"A", "B", "C"}), ("bob", {"Z"})):
    total = sum(i["cost"] for i in load(who + "-total"))
    got = {}
    for i in load(who + "-by-tag"):
        if fault == "rest-lost" and i.get("untagged"):
            continue
        v = "without" if i.get("untagged") else i["tagValue"]
        got[v] = got.get(v, 0) + i["cost"]
    if fault == "mixed" and who == "bob":
        got["A"] = 0
    print(who, {k: round(v, 6) for k, v in sorted(got.items())}, "total", round(total, 6))
    ok = ok and set(got) == values | {"without"} and abs(sum(got.values()) - total) < 1e-6 and total > 0
sys.exit(0 if ok else 1)
PY
  report() { python3 -I "$WORK/report.py" "$WORK" "$1"; }
  check "showback's costs by cost-center: each customer's own values, and with the rest the customer's total" report none
  plant "the costs without the tag left out" report rest-lost; plant "a value of the other customer" report mixed
fi

step "7. the list is gone, and back"
plant "the reader says that the list is gone" reader_says "holds no key"
E2=$(entries); k -n $NS delete configmap tag-keys >/dev/null
check "the reader says so" until_ok 20 reader_says "holds no key"
if [ $LEDGER_TAGS = 1 ]; then
  check "the open entries lost their tags" until_ok 20 ledger_is "$NONE"; sleep 40
  # a1, a2 and b1 with their Services.
  check "with one new entry each" test "$(entries)" = $((E2 + 6)); make_list
  check "the list is back, and so are the tags" until_ok 20 ledger_is "$LATER"; check "with one new entry each" test "$(entries)" = $((E2 + 12))
else sleep 40; make_list; check "no entry for it" test "$(entries)" = "$E2"; fi

step "8. the way back: off, then collector $FROM_VERSION"
check "switched off" new
W3=$(next_full); check "off again: no record has a tag of an order" window_is "$W3" "$NONE"; check "as many rows as at the start" test "$(rows "$W3")" = "$N0"
[ $LEDGER_TAGS = 0 ] || check "the open entries lost their tags" ledger_is "$NONE"
E3=$(entries); check "rolled back" old
W4=$(next_full); check "$FROM_VERSION: as at the start" window_is "$W4" "$NONE"; check "no new entry" test "$(entries)" = "$E3"; check "the feeds of external resources are alive" feeds_ok
check "the hour that was rated keeps its tags" hour_is "$LAST"
[ $LEDGER_TAGS = 0 ] || check "no label that is not on the list was ever written to the ledger" clean_entries tags

echo; echo "RESULT pass=$PASS fail=$FAIL"; [ "$FAIL" = 0 ]
