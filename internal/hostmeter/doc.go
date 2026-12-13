// Package hostmeter is the host meter: it measures what each tenant's pods use on the host
// cluster, attributes each container to a blueprint by the image digest the host kubelet pulled
// (never by anything the child wrote), and posts the result to showback as source=host-meter.
//
// What is trusted and what is not:
//
//   - tenant: the krateo.io/tenant-user label of the host namespace (tenants cannot change it).
//     A pod in a namespace without it is out of scope.
//   - blueprint: status.containerStatuses[].imageID looked up in the parent-side blueprint image
//     index (package blueprintindex). Labels, annotations, names and the pod's image field are
//     tenant-writable and never read for attribution.
//   - entitlement: a digest match counts for blueprint X only if the pod's tenant is granted X in
//     the blueprint rollout record; otherwise the container is _unattributed.
//   - sandbox run namespaces (label krateo.io/sandbox-run-id, stamped by the platform and protected
//     from every other identity): the whole namespace is attributed to the blueprint named by its
//     label only if its krateo.io/chart-digest annotation equals the blueprint record's
//     approved.digest; otherwise it is _unattributed (see sandbox.go).
//   - quantity: pod and container timestamps times pod-spec requests, and the kubelet's
//     cumulative CPU counter (usageCoreNanoSeconds) as deltas, whichever is greater per window;
//     memory working set and PVC capacity are sampled gauges.
package hostmeter

import (
	"time"
)

// Metric names, units and sources, and the fallback blueprint values.
const (
	MetricCPU    = "compute.cpu"
	MetricMemory = "compute.memory"
	MetricPVC    = "storage.pvc"
	MetricActive = "blueprint.active"

	UnitCore     = "core"
	UnitGiB      = "GiB"
	UnitInstance = "instance"

	DefaultSource = "host-meter"

	// BlueprintUnattributed is a tenant container whose image is in no approved blueprint's
	// index entry (or in several): billed at the uniform compute rate, no blueprint fee.
	BlueprintUnattributed = "_unattributed"
	// BlueprintPlatform is the child's own control plane and platform components: metered, and
	// priced by the price list (0).
	BlueprintPlatform = "_platform"

	// ManagedByLabel is written by the vcluster syncer on every pod it syncs to the host
	// (overwriting a tenant label of the same name). A pod in a tenant namespace without it was
	// not synced from a child: it is the child's host-side control plane.
	ManagedByLabel = "vcluster.loft.sh/managed-by"
	// TenantUserLabel is the tenant identity on the host namespace.
	TenantUserLabel = "krateo.io/tenant-user"
)

// AllMetrics is the default emitted metric set.
var AllMetrics = []string{MetricCPU, MetricMemory, MetricPVC, MetricActive}

// Config configures the meter.
type Config struct {
	Org    string
	Source string
	// Interval is the usage window. showback prices one record per window.
	Interval time.Duration
	// Grace is how long after a window ends it is closed (the last kubelet status is in).
	Grace time.Duration
	// MaxLate is how long after its end a window that could not be closed is still retried;
	// after that it is a counted gap, never zero-filled.
	MaxLate time.Duration
	// Metrics is the emitted set. Only metrics with a price row should be emitted.
	Metrics map[string]bool
	// PlatformBlueprint is the index entry whose digests are the child's platform components.
	PlatformBlueprint string
	// Footprint is the _platform footprint check (a signal only, never a billing input).
	Footprint Footprint
	// DryRun computes and logs, and posts nothing.
	DryRun bool
}

// Footprint configures the _platform footprint check: a tenant whose _platform CPU or memory in a
// window exceeds Factor x the expected footprint is made visible (gauge, log marker). Nothing
// about billing changes: the records are posted exactly as measured.
type Footprint struct {
	Enabled bool
	// CPUCores and MemoryGiB are the expected _platform usage of one tenant.
	CPUCores, MemoryGiB float64
	// Factor is the multiple of the expected footprint above which a tenant is flagged.
	Factor float64
}

// Window returns the usage window containing t, [start, start+interval), UTC, aligned to the
// epoch: floor(t/interval)*interval. Same arithmetic as the collector's Window.
func Window(t time.Time, interval time.Duration) (time.Time, time.Time) {
	sec := int64(interval / time.Second)
	if sec <= 0 {
		sec = 300
	}
	start := time.Unix(t.Unix()/sec*sec, 0).UTC()
	return start, start.Add(time.Duration(sec) * time.Second)
}
