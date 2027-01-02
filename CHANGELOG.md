# Changelog

## Unreleased

- **Installations are collected independently of each other.** Each has its own attempt with a deadline of at most a third of the window, `collection.concurrency` (default 8) are asked at once, and one that has not answered after a tenth of its time leaves its slot (`slow` in `/status`).
- **The same for the one-minute samples and the health rows.** Each installation is read on its own, and health rows are written after two seconds for those that have answered. New reason `late` in `samples_skipped_total`.
- **Figures that showback could not take are kept and sent later**, under the record ids of their own window, also after a restart. `held_parts` and `heldSince` show them.
- **Complete usage windows after an outage of the source.** Windows in which an OpenStack did not answer are recorded once it answers again, as far as they can be proven: servers in full, volumes, snapshots and floating IPs with the least that is certain. Such records carry the tag `cmp.krateo.io/filled` (`complete` or `minimum`). Up to `collection.fillMaxAge` back (7 days; `0s` switches it off), also after a restart of the collector. What cannot be proven gets no record. Where a job archives or purges OpenStack's deleted servers, set `collection.deletedServersKept`: older gaps are then recorded as a minimum. The first measurement after this update is where it begins.
- **Two more tags on OpenStack records**: `cmp.krateo.io/project-row` on a project's own records, and `cmp.krateo.io/ended` on the last ones of a project or service that is gone. A consumer can tell "gone" from "not measured". Both keys are reserved. **The first one comes with the update, without setting anything**, because filling is on by default: every record of a project has one tag more; ids, quantities and the number of records stay the same. With `collection.fillMaxAge: 0s` neither is written.
- **Two Alerts** (`collection.gapAlert`, on by default, only where the cluster serves the Alert kind): windows without figures, and windows that stay without or have a minimum only. The same is an Event (`UsageGap`) on the `Openstack` object, and in `/status` (`windowsOpen`, `windowsFilled`, `windowsMinimum`, `windowsNotRecorded`) and the metrics.
- The Secret `cuc-windows-<id>` now exists for every installation and is written once per window. Nothing new is granted, neither here nor in OpenStack.
- **Going back** to an earlier release needs no step, unless `collection.fillMaxAge`, `deletedServersKept`, `concurrency` or `gapAlert` is set: take them out first, an earlier chart refuses them. The windows it measures are not filled when you update again: a measurement is used as the beginning of a gap only by the process that holds the Lease right after the one that wrote it. Windows that were still open at that moment stay without figures. This needs `controller.leaderElection` (on by default); without it nothing from before a start of the collector is filled.

## 0.16.0

- **Optional: the labels of an order as tags on its costs** (`childReader.orderTags.enabled`, off by default). For every order (composition) inside a customer's platform, the labels whose key is on the list `collection.resourceRecords.publishedTagKeys` names go on its compute and storage records and on its ledger entries (the order itself and its external resources), at most 16 per order, the first ones in the order of the list. Compute has a changed tag from the next window on; for external resources the whole hour gets the last tags of that hour. Record ids, quantities and the number of usage records do not change; an entry of the ledger gets a new revision when its tags change.
- **Tags on ledger entries need showback 0.17.0 or later.** An older one gets the entries without tags, the log says so, and everything else works as before. If showback refuses a tag, the entry is sent without tags: a label never costs an entry.
- **One right more, only when you switch it on:** the child reader may `get` the one ConfigMap with the list. The render refuses the switch without a list.
- **Before you roll back with `orderTags` on:** switch it off, wait for the next reading (one minute by default), then roll back. With the setting off (the default) there is nothing to do, and every record is what it was.
- **The Event that ends a condition on the `Openstack` object says what is over**, for example "All tags are sent again." for `UsageTagsNotSent`. Until now all of them had the same general sentence. Reasons, types and the moment they are written are unchanged.

## 0.15.0

- **The usage records of OpenStack carry the blueprint instance they belong to** (`compositionId`). It is the UID of the `Openstack` object in the installation's namespace of the child (`child.instanceResource`), read when the child is opened to create or rotate the reader, and once after this upgrade. The record ids stay as they were, so the window in which you upgrade is replaced, not counted twice. No object, several, or a child that refuses: the records are sent without an instance and `/status` says why. With `collection.resourceRecords` off (the default) the records are as in 0.14.x, plus `compositionId`, and without the reserved tag keys named below. They are sent at the same moment: no record waits for the instance. While the child cannot be asked, the records carry none; once it can, the current window's are sent once more with it, under the same ids.
- **Reserved keys are set by the platform only.** `composition_id`, `blueprint_version`, `class`, `basis`, `registry`, `storage_class`, `sandbox_run_id`, `charge`, `charge_type`, `krateo.io/request-defaults` and the collector's own `cmp.krateo.io/child`, `cmp.krateo.io/openstack-project` and `cmp.krateo.io/resource-tags` are never taken from an OpenStack tag; such a tag is left out, counted and reported. With `collection.resourceRecords` off every other project tag is on the records as in 0.14.x, whatever its form.
- **Optional: one record per server, volume, snapshot and floating IP, with its own tags** (`collection.resourceRecords.enabled`, off by default). The project's record then carries the rest of the project's total, so a project's sum is the same with the setting off and on. A resource's tag wins over the project's. With the setting on, a tag is sent only if its key is letters, digits, `.`, `-` and `_` (at most 63), its value at most 63, and the record has at most 50; others, also of the project, are left out whole, counted by reason and reported. **Metadata is not taken as tags**, except for the keys you name in `metadataTagKeys` or publish in a ConfigMap (`publishedTagKeys`). Tags that cannot be read are never treated as absent: that service's totals are kept for up to 24 hours and sent once the tags can be read. After that they are sent whole on the project, marked with the tag `cmp.krateo.io/resource-tags: not-read`, counted (`cmp_usage_collector_parts_sent_whole_total`) and reported, and are not split later. Totals that wait only for the instance are kept as long and then sent without it. At most `maxPerTenant` (300) resources of a tenant get records of their own; what does not fit stays in the project's record and is reported. More rows are stored: per window three for a server and one for everything else.
- **Conditions are reported as Events on the `Openstack` object**, one when a condition starts, changes or ends: `UsageTagsNotSent`, `UsageTagsUnreadable`, `UsageResourceLimit`, `UsageNotSplit`, `UsageNotDelivered`. If the child does not allow it, that is counted and nothing else changes.
- **Before you roll back with `resourceRecords` on:** switch it off, wait until the next window has started, then roll back. Rolling back at once counts the current window twice. With the setting off (the default) there is nothing to do.
- Nothing new is granted, except `get` on the one ConfigMap when you name one. The waiting totals are in a Secret of their own per installation, next to the reader credentials, with ids and quantities only.

## 0.14.2

- **The right for the platform's own programs is one fixed ClusterRole** (only with `childReader.platformPrograms.selectors`, `secretAccess: kyverno`). Kyverno binds it by a RoleBinding in every namespace labelled `krateo.io/tenant=true`; until now it generated a Role and a RoleBinding per composition. The new policy reads Namespaces, not compositions. Kyverno's background controller no longer gets `get`, `list` on pods, volume claims and pod metrics across the cluster: it gets `bind` on that one ClusterRole, manages RoleBindings and reads Namespaces. The reader can read in the same namespaces as before, and in a tenant namespace that holds no composition. Upgrading removes the Roles and RoleBindings of 0.14.0 and 0.14.1; rolling back creates them again. Removing the label removes the binding. With `childReader.kyverno.aggregateToBackgroundController: false`, Kyverno's own values must grant the three rights named above.

## 0.14.1

- **A compute row billed by use says when figures were missing.** Under `childReader.useFigures: "bill"` the `basis` tag is now `max` (every program had a figure), `some` (a part had them: those are billed by use, the rest on what they request) or `none` (no program had one: counted on the requests). Before, the last two were tagged `requests`, although with `some` part of the quantity was use. Quantities and record ids are unchanged, and under `off` and `report` the records are the same as in 0.14.0. showback stores the tag as it is; no showback version is required. Anything that selects rows by `basis: max` to find use now misses the `some` rows.

## 0.14.0

- **The platform's own programs on this cluster can be counted** (`childReader.platformPrograms.selectors`, empty by default). Pods of a child's composition namespace that a selector matches, and their volume claims, are counted on that child's platform line; use figures follow `useFigures`. With selectors set a Role per tenant namespace lets the reader `get` and `list` pods and claims there (and pod metrics unless `useFigures` is `off`), generated by a second Kyverno policy. **For that, Kyverno's background controller is given `get` and `list` on pods and volume claims (and, where use figures are read, pod metrics) cluster-wide** (an aggregated ClusterRole, `childReader.kyverno.aggregateToBackgroundController`); the reader itself is not. `{compositionName}` in a selector stands for the composition's name and `{spec.<path>}` for a string field of its spec; selectors that match nothing for a child are reported; what two compositions of one namespace both select is counted for neither, reported, and counted by the Alert, as is a failed read (`cmp.usage.platform_programs_missing`).
- **Billing by use must now be switched on** (`childReader.useFigures: "off" | "report" | "bill"`, default `off`). Until this release a child that served pod metrics was billed on the larger of request and use. **At the default it is billed on its requests**, and it is no longer asked for the figures: such a child's compute figure can be lower than before. `report` reads and shows them (`child_reader_use_figures_children`, `child_reader_use_above_requests`) and bills requests; `bill` bills the larger of the two, per running program, never less than the request. In `report` and `bill` a second Alert counts `cmp.usage.figures_missing` (`childReader.figuresAlert`). In `bill` a container is counted as using at most its limit, and one without a limit at most `childReader.useCeiling` (CPU and memory per container), which `bill` requires; what is cut is logged and shown (`child_reader_use_cut`).
- **Pod metrics are asked for again.** A child that did not serve pod metrics was asked again only when its credential changed. It is now asked about every minute. Where it starts to serve them they are read from then on (see `useFigures`); windows already written are not recalculated.
- **How many programs had a use figure** is shown: `child_reader_use_figures_children{visible="all"|"some"|"none"}` and a log line when a child changes.
- **A child that refuses the reader is reported.** Each refused snapshot (`forbidden_kind`, `unauthorized`) logs `cmp.usage.read_refused`, and a new Alert counts the line, and that of platform programs left out (`childReader.alert`, on by default, rendered only where the cluster serves the Alert kind). Nothing is recorded for that time, as before.
- **The blueprint records can be left unread** (`childReader.index.enabled`, `hostMeter.index.enabled`, both `true` by default). `false` creates no Role or RoleBinding in the records' namespace, which then need not exist, and every composition Kind is `_unattributed`. No Kind is then known to be metered by an adapter, so what an adapter meters in a child is counted twice: switch it off only where there are no records.

- **Text of the two alerts.** The integrity and health alerts carry their text in `spec.description`. It was in `spec.message`, a field the Alert kind does not have, so it was not shown anywhere.

## 0.13.1

- **The health loop gets its configuration.** With `health.enabled` (the default) it writes one row per tenant and component per `health.interval` (and `_service`, the worst of them) in `health.clickhouse.database`.`table`. At the defaults and 8 rows a window that is 480 rows per tenant and hour, about 45 KB uncompressed and 18 KB on disk (about 0.4 MB a day; measured on generated rows, the size depends on the reason texts). The collector's ClickHouse user needs `INSERT, CREATE TABLE` on that one table, as before. The table has no time-to-live.
- **Clearer ends for wrong settings.** A collection `tick` or `perChildTimeout`, or a sandbox meter `tick`, of zero or less is refused at start with a message. A shutdown in the middle of a health evaluation is not counted as a failed health write.

## 0.13.0

- **A kind that loses a served version no longer stops the reading of that child.** After a blueprint's older version is no longer served, a listing of the child's compositions at that version answered NotFound from the discovery the reader had cached (kept up to 10 minutes), so nothing of that child was read until the cache expired. A NotFound on that listing now forgets the cached discovery and tries once more with a fresh one; any other error, and a second NotFound, fails as before (class `unreachable`, no heartbeat, nothing written as zero).

- **Optional: count what the parent keeps free for a container that states no request (`childReader.requestDefaults.enabled`, off by default).** The parent cluster writes the `defaultRequest` of the LimitRange of a customer's namespace into ITS copy of a pod; inside the customer's platform the container states nothing, so it counted as 0 core and 0 GiB although that room is reserved. With the switch on the reader reads the LimitRanges of the namespace each child's composition lives in (the right `get`, `list` on `limitranges` is added to the reader's ClusterRole, and only then), and for each container and resource that states no request counts the default, as Kubernetes does: the stored `defaultRequest` (a LimitRange that sets only a default limit has it set to the same value by the API), a request written as 0 is a stated request, a container with a limit and no request has the limit, and where several LimitRanges set the same resource the lowest value is taken (the apiserver applies one of them, not always the same one; with several the figure can be lower than what the parent reserved, one LimitRange per namespace is exact, and a namespace with several is counted in `child_reader_request_defaults_children{state="several"}` and logged once an hour; checked against a real apiserver in `internal/childreader/kindcheck_test.go`, run on kind). Init containers are not counted, as before. A row that has such a container carries the tag `krateo.io/request-defaults=limitrange` next to `basis`. A changed LimitRange acts from the next window; a read that is refused or fails keeps the last known defaults (none if there never were any), is counted (`child_reader_refresh_failures_total{what="limitranges"}`, `child_reader_request_defaults_children{state="unreadable"}`) and logged at first and then once an hour, never silently. **Switch it on only with a showback release that knows the tag `krateo.io/request-defaults` as one of the platform's own tags; an older showback lists it as a tag of the customer.** **Before you upgrade:** nothing changes while the switch is off (no read, no right, same figures). Turning it on raises the compute amounts from the next window on; windows already written are not recalculated. See `docs/child-reader.md`, "Requests the parent adds".

## 0.12.0

- **Rows of one window that differ only in blueprint version or registry are one record.** The quantities are summed, the version and registry are those of the version with the larger sum (the later version on a tie), and the record id is unchanged.
  The basis is `requests` unless every part was `max`. The observed total is unchanged.

- **The reader keeps what it knows when an answer from the parent is empty or partial.** A window is written only from a complete snapshot.
  - A blueprint-record read replaces the mapping only when it is not empty and every record that exists is readable.
  - An empty read where the mapping was not empty keeps the known mapping (`child_reader_refresh_failures_total{what="records_empty"}`), logged at first and then once an hour with the time since when.
  - A record that exists but cannot be read now keeps the Kind it had (`what="records_partial"`); a record that is deleted is still dropped.
  - A known child whose composition is listed without its tenant label keeps its state, open windows and rows and stays in the roster (`what="children_unlabelled"`).
  - A child that is not listed is kept for one more listing and removed, with its rows ended, only when the next listing confirms it, at once if it was seen with a deletion timestamp (`what="children_shrunk"`).
  - A process that has not read the blueprint records once takes no snapshot and writes nothing until it has (`child_reader_polls_total{result="incomplete"}`).
  - Each of these is counted every time and logged as an error at first, then once an hour.
  - Limit: a record that cannot be read at the first reading after a start is unknown, so its Kind has no application until it is readable.

- **Optional encrypted connection to ClickHouse.** With an `https://` `health.clickhouse.url` the server certificate is verified against the system roots; `health.clickhouse.tls.caBundle {configMap, key}` (`CMP_USAGE_COLLECTOR_HEALTH_CLICKHOUSE_CA_FILE`) adds a CA to them and `health.clickhouse.tls.serverName` (`..._SERVER_NAME`) names the server when it is not the host of the URL. The check is always on (the lowest version is TLS 1.2, nothing skips it), and only the ClickHouse client uses the settings: it gets a transport of its own, `http.DefaultTransport` is untouched. The CA file is read again for every new connection, so a changed CA needs no restart, and a connection that was open when the file changed is closed (idle ones at once, a busy one when its request ends) and not reused; this client ignores `HTTP_PROXY`/`HTTPS_PROXY`; a CA file that goes bad later keeps the last good CA and is logged once. A CA file that is missing, unreadable or holds no certificate, and a CA or name with an `http://` URL, refuse the start. Off by default: with both settings empty the chart renders what it rendered before and the client is unchanged.

## 0.11.5

- **A changed object never reuses the open revision's start.** A changed row (quantity, unit, class or other attribute) became a new revision starting at the poll time, but when the clock had stepped back it was clamped to the open revision's own `revision_start`. The ledger key holds that start and not the class, so the new revision replaced the open one under the same key instead of following it, and showback could then hold the old and the new class side by side. A changed row now starts at the later of the poll time and one millisecond after the open revision's start.

## 0.11.4

- **An unset `showback.url` is refused by the schema.** `values.yaml` no longer carries `showback.url: ""`, so a release without it fails with `/showback: missing property 'url'` instead of passing the schema as an empty string and failing later in the template. An explicitly empty value is still refused by the template. The value was always required; nothing that rendered before changes.

- **A showback that does not announce a capability yet no longer crash-loops the readers.** The child reader and the sandbox meter exited when `GET /v1/capabilities` did not announce `usagePieces`, `usagePieceEpoch` (with a Lease) or `usageSamples` (with samples on), so rolling showback and the reader together restarted the pod until showback was ready. They now stay up, not ready (`/readyz` answers 503; `/healthz` keeps answering, and the chart's readiness probe now uses `/readyz`), post nothing and mark no window, ask again with a bounded, jittered backoff (2s growing to 30s), log one line when they start waiting and one when they go on, and start as soon as the capability appears. The wait runs before the sampling Lease is requested, so a waiting pod holds no Lease and never blocks a working holder. In the OpenStack collector only the sample loop and the pod's readiness wait; the billing window keeps running. New gauge `cmp_usage_collector_waiting_for_showback_capability{capability}` (1 while waiting). A showback that cannot be asked at all (down, a refusal, an unreadable token file, a malformed URL) is still retried for 30s and logged as an error, never waited for.

## 0.11.3

- **Observed compute no longer exceeds the attributed rows for pods that start between two polls.** The observed total used to count a pod for the whole poll interval in which it appeared, while its row counted it from its start, so any short-lived pod (a Job or CronJob pod, a restarted pod) left a small positive difference (about 0.1 % of a host) and the unattributed check warned for that window. Both sides are now folded from the same per-pod and per-PVC observation over the same span, for every tenant and namespace. A pod in no composition still counts in the observed total and in no attributed row, so the unattributed check still reports it.

## 0.11.2

- **A holder without an epoch is visible.** A process that becomes the sampler but cannot establish its Lease epoch (the Lease is not recorded as held by it, or its creation time cannot be read) samples without one, and the billing fence does not cover its records: it used to say so in one Info line. It now logs an error ("billing is NOT fenced for them") and raises `cmp_usage_collector_lease_tenure_unestablished_total` (the host-meter metrics endpoint); alert on the counter rising.

- **Billing is fenced by the lease epoch.** The sampling Lease keeps two holders' tenures disjoint under its own timing, but it is not a fence: a holder
  frozen past the lease duration can finish one more poll after its successor took over, and the two pieces of that window would both be
  summed. Every holder now reads its tenure when it acquires the Lease (the `epoch`, the Lease's `leaseTransitions`, and `leaseCreated` in the `lease acquired` log
  line) and puts it on every usage record it posts: `piece_epoch`, `piece_lease` (`<namespace>/<name>`) and `piece_lease_at` (the Lease's creation time). An epoch is
  comparable only within one Lease (the child reader and the sandbox meter hold different ones) and a Lease deleted and created again restarts at 0, so showback
  orders tenures by (creation, epoch) and compares only within one Lease and one series; showback 0.13.3 rates a piece only for the part of its span that no
  piece of a higher tenure covers, the newer tenure's piece whole. A holder whose epoch cannot be established (the Lease is not recorded as held by it, or
  its creation time cannot be read) sends none, never an epoch 0 that any other holder would outrank. The tenure is not part of the record id, so a window one holder covered keeps its id. Without a Lease nothing is sent
  (the records are byte-identical to before). **A sampler that holds a Lease refuses to start against a showback that does not announce `usagePieceEpoch`
  (404 or absent), so the rollout keeps the old pods; the chart's `krateo.io/requires-showback` floor is now `>= 0.13.3` (`showback.PieceEpochFloor`; a
  test keeps them equal). Roll showback first.** The OpenStack collector is not affected (it posts whole windows with fixed ids).

## 0.11.1

- **The showback floor is now machine-readable.** The chart declares `krateo.io/requires-showback: ">= 0.13.2"` (with a `-reason`), the annotation the
  installer's chart-floor check parses, so a pin of showback below 0.13.2 is refused before the roll instead of the collector refusing to start
  (0.13.2 is the first showback that announces `usageSamples`). `showback.SamplesFloor` is the same number the process enforces at start, named in its
  error message, and a test keeps the annotation and the constant equal.

## 0.11.0

- **One-minute utilization samples, beside the billing window.** The billing window is the price list's unit (one sample per
  window), so it can not be shortened without scaling every cost; a utilization page needs a finer series. A new, separate,
  non-billable feed posts to showback's `POST /v1/samples`: (1) the child reader folds the same polls into one-minute windows
  (the same time-weighted arithmetic as the billing window) and posts the **whole** minutes, the tenant's total per metric and
  each composition's sum; (2) the OpenStack collector gets a second loop that reads what a project *uses* (instances, vCPU, RAM,
  storage, floating IPs) once a minute with the **reader credential only** (never the admin credential, never a bootstrap,
  never the installation capacity, which stays at the window) and posts the tenant's sum per metric. A minute covered in
  pieces, or read partially, is not written (counted in `*_samples_skipped_total` by reason) and is never zero-filled. Off by
  default (`samples.enabled`, `--samples`); the process refuses to start against a showback that does not announce
  `usageSamples`. Billing is untouched: tests prove the usage and observed rows are identical with samples on and off.
  **Floor with samples on: showback 0.13.2 (announces `usageSamples`) with its `samples.enabled` and `samples.retentionDays` set.**

## 0.10.0

- **Fix: an upgrade no longer drops the usage window that spans the restart.** The sandbox meter and the child reader were
  Deployments with `strategy: Recreate`, and a process wrote a window only `grace` after it ended and never on exit, so the
  old pod stopped with the window in progress unwritten and the new pod started with an empty accumulator: that window was
  gone for good (gauge windows are never backfilled). Now: both Deployments use `RollingUpdate` (`maxSurge: 1`,
  `maxUnavailable: 0`) with `terminationGracePeriodSeconds: 60`; each takes a `coordination.k8s.io` Lease (chart value `lease`,
  a Role for that one Lease; client-go leader election with `ReleaseOnCancel`) so one pod samples at a time and the new pod waits
  as a standby; on SIGTERM the holder stops sampling, posts its **piece** of every window it touched (bounded to 20s), then
  releases the Lease. A piece is the span of one window one holder covered; its quantity is the integral over the span divided by
  the whole window, so the pieces add up to the window; the pieces of two holders are disjoint (a holder covers nothing before
  it acquired the Lease). A window covered by one holder end to end keeps exactly its record id; any other piece's id also hashes
  its start, and carries `piece_start` and `piece_end` as record fields (not tags). The observed totals are posted per piece (`piece_start`). A
  killed process (OOM, node loss) still leaves a gap, and the seconds between a release and the next acquisition are counted for
  nothing and logged (`lease acquired ... handover`). **Needs showback with `GET /v1/capabilities` announcing `usagePieces` (migration 019: pieces are summed, not
  replaced): roll showback first.** The sampler asks showback at start and refuses to run against one that answers 404, so the pod never
  becomes Ready and the rollout keeps the old pods running (a showback that cannot be asked, down or migrating, does not stop the start).
  **Floor: showback 0.13.0** (collector 0.10.0 and later); it is noted at `showback:` in `values.yaml`, and the installer pins showback before this chart. New proofs: unit tests for the lease gating, the stop order (flush, then release), disjoint
  pieces across a simulated handover, id stability; `hack/kind/e2e-handover.sh` (workflow `e2e-handover`).

- **Upgrade to 0.9.0 before moving Kyverno to 1.20.** Kyverno 1.20 refuses to install the legacy `kyverno.io` policies that 0.8.3 and earlier ship ("removed execution of legacy kyverno.io policy types"), so an upgrade from them cannot happen on 1.20; `e2e-upgrade-grants` asserts that refusal and that a fresh 0.9.0 install grants.

- New proof of the upgrade path of the Kyverno grants: `hack/kind/e2e-upgrade-grants.sh` (workflow `e2e-upgrade-grants`) installs chart 0.8.3 (legacy ClusterPolicies) on a real Kyverno, upgrades to this chart (GeneratingPolicies) and watches the generated Roles and RoleBindings: they are replaced (new UIDs) within a fraction of a second and exist with the exact rules afterwards.

## 0.9.0

- **The chart's two Kyverno grants are `policies.kyverno.io/v1` GeneratingPolicies, no longer legacy `kyverno.io/v1`
  ClusterPolicies** (Kyverno 1.20 stops enforcing the legacy kinds, so the grants would silently stop being generated).
  `<release>-child-reader-secret-grant` (child reader) and `<release>-child-kubeconfig-grant` (collector) keep their names,
  match scope (the trigger kind at every API version, in namespaces labelled `krateo.io/tenant=true`; the child reader's
  also on `/status` and only once `status.childAccess.secretRef.name` is set), generated objects (a `Role` with `get` on
  exactly one named Secret and its `RoleBinding`, same names, namespace, labels, subjects), `synchronize` and
  `generateExisting`. The legacy objects are removed from the chart, so a chart upgrade replaces them. Each grant also
  ships a read-only ClusterRole aggregated into Kyverno's **reports controller** (`get`/`list`/`watch` on the trigger kind):
  a GeneratingPolicy is not Ready without it. Needs Kyverno 1.17 or later (`policies.kyverno.io/v1`, served by 1.19 and
  1.20). The grants keep working across a trigger CRD version flip (a new version served, the old one unserved), with no Kyverno
  restart (proven in the e2e). Kyverno resolves wildcard API versions from the discovery it holds at start, so a trigger
  CRD that did not exist when Kyverno started needs one restart of its background and admission controllers.
  New proof: `hack/kind/e2e-kyverno-grant.sh` (workflow `e2e-kyverno-grant`, Kyverno 1.19.2 and 1.20.0) runs both policies
  on a real Kyverno and asserts the generated objects; the chart tests and the render checks assert no `kyverno.io/` object
  is rendered.

- Third-party images are at their latest stable release, each pinned by version and digest: the Go builder (golang 1.27.5, Debian trixie) and the distroless runtime base (static, Debian 13) of the controller image, and the test images of the kind end-to-end scripts and the test workflow (alpine/k8s 1.37.4, busybox 1.38.0, curl 8.24.0, python 3.15.3, pause 3.10.2, ClickHouse 26.11.25.11).

## 0.8.3

- **Fix: a deleted tenant's feeds no longer read as stale for ever.** After every successful listing of the children
  the child reader posts the set of live tenants (`POST /v1/roster`, `{"observed_at", "tenants": [...]}`), and
  showback stops expecting heartbeats from a tenant that is not in the latest roster (its usage history is kept).
  Only a complete listing posts a roster: `KubeParent.Children` now fails when any served version of the
  composition kind cannot be discovered or listed, and when no version of the kind is served (a CRD roll; it used to
  return an empty list, which would have posted an empty roster and retired every tenant), where it used to return the children of the versions that
  answered (the reader keeps the known children on a failed listing, and posts no roster). **Needs a showback that
  serves `/v1/roster`** (showback releases first); against an older showback the post is refused, logged and
  counted (`postFail` kind `roster`) and nothing else changes.

## 0.8.2

- **Fix: the child platform's own pods are no longer `_unattributed`.** `childReader.platformNamespaces` (new, a
  list, default `krateo-system`, `kyverno`, `kube-system`; env `CHILD_READER_PLATFORM_NAMESPACES`, flag
  `--child-platform-namespaces`) names the child namespaces whose pods are the child composition itself. Before,
  only `krateo-system` was, so the child's Kyverno and CoreDNS pods landed in `_unattributed` every window. The legacy
  single `childReader.platformNamespace` is no longer defaulted; when set it is added to the list (union). Pods
  elsewhere without `krateo.io/composition-id` stay `_unattributed`; labelled pods keep their composition.

## 0.8.1

- **Fix: the chart is instantiable as a composition with the CR the installer emits.** The schema root no longer
  lists `image`, `showback`, `record`, `collection` and `collector` as `required`: the generated CRD carries no
  `default`, so a CR holding only `collector`, `hostMeter`, `childReader` and `showback.url` was refused with
  `Required value`. Helm merges `values.yaml` before validating, so the render is unchanged (`showback.url` stays
  required inside `showback`, and the chart still fails without it). "At least one of `collector.enabled`,
  `hostMeter.enabled`, `childReader.enabled`" is unchanged: enforced at render by `templates/validate.yaml`
  (core-provider's generator drops a root-level CEL rule when the root also carries the conditional `allOf`, so it
  cannot be a CRD constraint). `hack/crdgen-live.sh` admits the minimal CR against the generated CRD, with a planted
  control that restores root `required` and must fail.

## 0.8.0

**Breaking change (values and binaries):** the host meter's tenant path is replaced by the child reader.
Update your values before upgrading.

- **New: the child reader** (`childReader.enabled`, default `false`; `host-meter child-reader`). It reads each
  tenant child through the read-only credential the tenant's SelfserviceKrateo publishes in
  `status.childAccess`, and posts compute rows (source `host-meter`, per 5-minute window per composition,
  `max(requested, used)` when the child serves pod metrics, else requests; tag `basis`), resource ledger
  revisions from `showback.krateo.io` MeterDefinitions (poll-and-diff against `GET /v1/resources?open=true`),
  observed totals and heartbeats with the failure classes `unreachable`, `unauthorized`, `forbidden_kind`,
  `no_credential` and `never_observed` (`ok` only after a complete snapshot). See `docs/child-reader.md`.
- **MeterDefinition status counts**: the child reader writes `status.childrenWatched` and
  `status.objectsObserved` on each MeterDefinition (merge patch on `/status` naming only those two fields,
  on change, at most once a minute per definition). RBAC: `patch` on `meterdefinitions/status`.
- **Chart**: `childReader.*` values; RBAC to list/watch the composition kind and MeterDefinitions
  cluster-wide and no Secret read; a Kyverno policy that generates, per tenant namespace, a Role with `get`
  on exactly the Secret the composition names (`childReader.secretAccess=kyverno|none`); an optional egress
  NetworkPolicy (`childReader.networkPolicy`, `childAPI.to` required when on).
- **Removed** (values refused by the schema, no alias): the kubelet `/stats/summary` sampler and the
  `nodes/stats` RBAC, the host pod listing of tenant namespaces, the vcluster label logic, the platform
  digest set and its writer (`hostMeter.indexWriter`, the `index-writer` mode and Deployment), the platform
  footprint check (`hostMeter.platformFootprint`) and its Alert, the platform-stale Alert, the per-blueprint
  image attribution (the image index and the tenant claims), the blueprint rollout read
  (`hostMeter.rollout`), `hostMeter.platformBlueprint`, and the `blueprint.active` metric.
- **Kept**: the OpenStack adapter and its health loop, and the sandbox meter (`host-meter sandbox`, was
  `host-meter meter`): sandbox run namespaces are still metered under the tenant the platform stamped, now
  on requests (no kubelet read). Record ids of sandbox rows are unchanged.
- `hostMeter.metrics` no longer accepts `blueprint.active`. At least one of `collector.enabled`,
  `hostMeter.enabled` and `childReader.enabled` must be true.
- showback client: `POST /v1/resources`, `GET /v1/resources?open=true`, `POST /v1/observed`,
  `POST /v1/heartbeat`; `UsageRecord` gains the optional `composition_id`, `blueprint_version` and `class`
  (omitted when empty; the record id appends `composition_id` and `class` only when non-empty).
- CI: `e2e-child-reader` (a plain kind cluster as parent and child, a fake showback) replaces
  `e2e-host-meter`; the `no-vcluster-labels` job fails on any `vcluster.loft.sh` string outside the
  OpenStack adapter files listed in `.github/vcluster-label-allowlist.txt`; the `crdgen-kind` proof now
  covers the child reader's network policy rule.

## 0.7.1

**Deploy 0.7.1, not 0.7.0.** In 0.7.0 the requirement that an enabled platform source names its object
(`object.version`, `object.namespace`, `object.name`) was not enforced at admission, because core-provider's CRD
generator drops the schema's `if`/`then`. 0.7.1 enforces it. There is no values change from 0.7.0.

- **Admission now refuses an enabled platform source without its object.** The chart is installed as a
  composition, and core-provider compiles `values.schema.json` into the CRD that admits its custom
  resources. That generator drops the `if`/`then` that required `object.{version,namespace,name}` when
  `hostMeter.indexWriter.platform.enabled` is true, so `enabled: true` with no object was admitted and only
  failed later, at helm render time. The platform node now carries an `x-kubernetes-validations` rule
  (the JSON-schema form stays, helm still uses it); `group` and `resource`, when given, must be non-empty.
- `host-meter index-writer` checks the platform source (now including the group) before it contacts the
  API server, and exits non-zero naming the empty field. A unit test starts the binary and proves it.
- CI: `crdgen-kind` builds core-provider's generator at a pinned tag, generates the CRD from the working-tree
  chart, fails on any dropped-constraint warning that `hack/crdgen/covered-warnings.txt` does not account for,
  applies the CRD on a kind cluster and asserts that invalid platform values are refused and valid ones
  admitted. A planted control (the schema without the rule) must let the invalid values through.

## 0.7.0

**Breaking change (values):** `hostMeter.indexWriter.platform.compositionDefinition.{namespace,name}` is
replaced by `hostMeter.indexWriter.platform.object.{group,version,resource,namespace,name}` plus
`hostMeter.indexWriter.platform.statusPath`. The old key is refused by the values schema, with no alias.
When `platform.enabled` is true, `object.version`, `object.namespace` and `object.name` are required.
Update your values before upgrading.

New metrics:

- `host_meter_unattributed_digests{tenant}` (gauge)
- `index_writer_platform_missing_image_id` (gauge)
- `index_writer_platform_reads_total{result}` (counter)
- `composition_images_projection_last_read_timestamp_seconds{tenant}` (gauge)
- new `reason` values on `index_writer_refused_total`: `platform_invalid_digest`, `tenant_claim_shadowed`,
  `claim_not_observed`, `claim_not_granted`, `claim_unknown_kind`, `claim_stale`, `claim_no_digest`,
  `projection_unreadable`, `index_writer_platform_reads_total{result="stale"}`
- `index_writer_platform_stale` (gauge, 1 while the platform value is stale or absent)
- log marker `cmp.index.platform_stale`, counted by the new Alert `<release>-platform-stale`
  (`hostMeter.indexWriter.platform.alert.*`; defaults 30 lines in 1h)

Changes:

- **Breaking (values):** the index writer's platform source no longer reads one CompositionDefinition's
  `status.chartImages` (it is per type and rendered at chart defaults, so installed overrides never
  reach it). `hostMeter.indexWriter.platform.compositionDefinition.{namespace,name}` and the
  flags `--platform-cd-namespace` / `--platform-cd-name` (env `INDEX_WRITER_PLATFORM_CD_*`) are removed,
  with no alias. The source was off by default. It now reads a status field projected onto any one
  object: `hostMeter.indexWriter.platform.{enabled, object.{group, version, resource, namespace, name},
  statusPath}` (defaults `composition.krateo.io`, `installers`, `status.platformImages`; `object.version`,
  `object.namespace` and `object.name` required when enabled, no default, no discovery; enforced by the schema and
  at startup). Env `INDEX_WRITER_PLATFORM_SOURCE_*`; flags `--platform-source-*`. Digests must match
  `sha256:<64 hex>`, others are dropped and counted (`index_writer_refused_total{reason="platform_invalid_digest"}`);
  `missingImageID > 0` is logged and exposed (`index_writer_platform_missing_image_id`); an absent object
  or field keeps the previous entry and is counted (`index_writer_platform_reads_total{result}`). The
  entry key is now the sha256 of the digest set rather than a chart digest. RBAC: a Role with `get` on
  that one resource name, templated from the values.
- Host meter: gauge `host_meter_unattributed_digests{tenant}`, the distinct image digests a tenant ran
  that no index entry holds.
- Tenant image claims (`hostMeter.indexWriter.tenantClaims.enabled`, default `false`): the index
  writer records, per tenant, the digests the host ran in that tenant's namespace that the global
  index does not know, for blueprints the tenant holds (`blueprint-tenant-images-<tenant>` in the
  index namespace). The meter consults a tenant's claims only when the global lookup returns
  nothing. A child is treated as another composition of the parent: the collector never reads into
  a child, and no child kubeconfig or credential exists anywhere in it. The composition list is the
  per-composition breakdown (`status.runningImagesByComposition`: `{compositionId, group, kind, namespace, images}`) projected on
  the tenant's own parent object (`SelfserviceKrateo`, in its host namespace); the proof is the host
  pods the vcluster syncer created there, which keep the `krateo.io/composition-id` label. A digest
  is claimed only if a synced pod of that tenant's namespace carrying the claiming composition's id
  ran it (init containers included); pods without the label, with another id, or in another tenant's
  namespace prove nothing. Fields listed in `status.unrefreshedFields` add no claims. New counters:
  `index_writer_refused_total` reasons `tenant_claim_shadowed`, `claim_not_observed`,
  `claim_not_granted`, `claim_unknown_kind`, `claim_stale`, `claim_no_digest`,
  `projection_unreadable`; gauge `composition_images_projection_last_read_timestamp_seconds{tenant}`.
  Values: `tenantClaims.projectionGroup`, `projectionKind`, `projectionResource`, `imagesField`
  (no reader Secret, group or timeout settings). RBAC: `list` on the projection resource, no
  Service and no Secret. The index guard must admit the new ConfigMap kind before this is turned on.
- Platform source: a stale value is now a signal. If the object's `status.unrefreshedFields` lists the
  last segment of `statusPath` (the projecting controller kept an old value because its pass failed or
  yielded nothing), the source keeps the previous index entry, counts
  `index_writer_platform_reads_total{result="stale"}`, sets the gauge `index_writer_platform_stale` to 1
  and logs once per transition. An enabled source whose field (or object) is absent sets the gauge to 1 too.
  `unrefreshedFields` is read defensively: absent or not a list means not stale. While stale it logs the marker `cmp.index.platform_stale`
  (on the transition, then once a minute), and the platform Alert `<release>-platform-stale`
  (`hostMeter.indexWriter.platform.alert`, default 30 lines in 1h) counts it; see
  [host-meter.md](docs/host-meter.md#the-platform-entry).

## 0.6.0

- Index writer: a platform source (`hostMeter.indexWriter.platform.enabled`, default `false`). It
  reads one CompositionDefinition (default `krateo-system/installer`), uncached, and writes its
  digest-bearing `status.chartImages` into `blueprint-images-<hostMeter.platformBlueprint>` under
  the key `sha256-<chartDigest>` with `metering: host`, with no blueprint record. It requires
  `renderedWith` to be exactly `defaults+render-values`; any other value is skipped with a log line
  and `index_writer_refused_total{reason="platform_rendered_with"}`. While it is on, the record
  and sandbox sources (and a CompositionDefinition labelled with the name) never write that entry
  (`reason="platform_name_reserved"`). Only digests the entry does not hold yet are added, so a
  new chart digest does not copy the whole set. Needs a Role granting `get` on that one
  CompositionDefinition by name (rendered by the chart).
- Host meter: a `_platform` footprint check (`hostMeter.platformFootprint`, default off): a tenant
  whose `_platform` CPU or memory in a window exceeds `factor` x the expected `cpuCores` /
  `memoryGiB` is made visible: gauge `host_meter_platform_footprint_ratio{tenant,resource}`,
  counter `host_meter_platform_footprint_exceeded_total{resource}`, a log line carrying
  `cmp.platform_footprint.exceeded`, and an Alert counting that line. A signal only: the posted
  records are unchanged.

## 0.5.0

- Chart: `collector.enabled` (default `true`, so existing installs render the same). `false` leaves
  out everything that belongs only to the OpenStack collector (Deployment, Service,
  ServiceAccount, RBAC and reader-store namespace, integrity and health Alerts, child-kubeconfig
  Kyverno policy) so the host meter can be installed alone. The values only the collector reads are
  then not required. Both `collector.enabled` and `hostMeter.enabled` false fails the render.

## 0.4.3

- The host meter meters sandbox run namespaces (`bp-sbx-<runId>`, label `krateo.io/sandbox-run-id`)
  under the tenant stamped on them, and attributes their usage to the blueprint only when the
  namespace's `krateo.io/chart-digest` equals the blueprint record's `approved.digest`. An absent,
  malformed or different digest is billed as `_unattributed` and counted in
  `host_meter_sandbox_refused_total{reason=absent|malformed|mismatch}`, once per namespace and
  reason. Tenant namespaces are unchanged. See `docs/host-meter.md`.

## 0.4.1

- The record id now follows showback 0.4.0: `deterministicID(source, org, tenant, blueprint,
  resourceId, metric, windowStart)`, with the source first. The collector posts with
  `cmp-usage-collector` and the host meter with `host-meter`, and each id is derived from the
  source its record carries. Requires showback >= 0.4.0.
- Record ids differ from 0.4.0's (the source is now part of the hash), so windows already
  collected by 0.4.0 are not replaced when re-collected: they are stored again under the new id.

## 0.4.0

Breaking.

- The collector Deployment's selector now includes `app.kubernetes.io/component: collector`, so
  the collector, the host meter and the index writer select disjoint pods. A Deployment's selector
  is immutable: **delete the collector Deployment before upgrading** (for example
  `kubectl -n <ns> delete deployment <release>-cmp-usage-collector`); the upgrade recreates it.
  The Service already selects the collector only.
- Added the host meter (`hostMeter.enabled`, off by default) and the blueprint image index writer
  (`hostMeter.indexWriter.enabled`, off by default); see `docs/host-meter.md`.
- The host meter reads the kubelets directly (`nodes/stats get`, certificate verified against the
  cluster CA), never through `nodes/proxy`.
- The host meter's ServiceAccount needs a writer entry in showback (`source: host-meter`); see
  `docs/host-meter.md`.
