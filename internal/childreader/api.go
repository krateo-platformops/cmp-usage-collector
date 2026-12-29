package childreader

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// Failure is why a snapshot of a child could not be completed. Its Class is the heartbeat status.
type Failure struct {
	Class  string
	Detail string
}

func (f *Failure) Error() string { return f.Class + ": " + f.Detail }

// classify turns an error of a read into a Failure. what names the kind being read (never a
// payload). 401 -> unauthorized, 403 -> forbidden_kind, anything else (network, timeout, 5xx) ->
// unreachable.
func classify(err error, what string) *Failure {
	var f *Failure
	if errors.As(err, &f) {
		return f
	}
	switch {
	case apierrors.IsUnauthorized(err):
		return &Failure{showback.StatusUnauthorized, "unauthorized reading " + what}
	case apierrors.IsForbidden(err):
		return &Failure{showback.StatusForbiddenKind, "forbidden reading " + what}
	}
	detail := "cannot read " + what
	var ne net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		detail += ": timeout"
	}
	return &Failure{showback.StatusUnreachable, detail}
}

// ErrKindNotServed: the child serves no resource for a (group, kind). That is zero objects, not
// a failure, unless discovery itself was incomplete.
var ErrKindNotServed = errors.New("kind not served")

// ErrMetricsNotServed: the child does not serve metrics.k8s.io pods to this identity.
var ErrMetricsNotServed = errors.New("pod metrics not served")

// PodUsage is the used CPU (cores) and memory (GiB) of one pod's regular containers by name.
type PodUsage struct {
	CPU, MemGiB map[string]float64
}

// ChildAPI is what the reader reads from one child. Read-only by construction; every method may
// return a *Failure (or an error classify turns into one).
type ChildAPI interface {
	Pods(ctx context.Context) ([]corev1.Pod, error)
	PVCs(ctx context.Context) ([]corev1.PersistentVolumeClaim, error)
	// Compositions lists the objects of every kind served in group composition.krateo.io.
	Compositions(ctx context.Context) ([]unstructured.Unstructured, error)
	// Objects lists every object of a kind (all namespaces). ErrKindNotServed when the child
	// has no such kind.
	Objects(ctx context.Context, group, kind string) ([]unstructured.Unstructured, error)
	// MetricsServed probes metrics.k8s.io/v1beta1 pods.
	MetricsServed(ctx context.Context) bool
	// PodMetrics lists the pod metrics, keyed "<namespace>/<pod>".
	PodMetrics(ctx context.Context) (map[string]PodUsage, error)
}

// Opener builds a ChildAPI from a kubeconfig (the bytes of the Secret; never logged, never kept
// beyond the call that opens the client).
type Opener interface {
	Open(kubeconfig []byte) (ChildAPI, error)
}

// SecretRef names a Secret key on the parent.
type SecretRef struct{ Name, Key string }

// ChildAccess is status.childAccess of a parent composition.
type ChildAccess struct {
	Version    string
	SecretRef  SecretRef
	Identity   string
	ObservedAt time.Time
}

// Child is a parent composition (a SelfserviceKrateo) that stands for one tenant child.
type Child struct {
	UID        string
	Name       string
	Namespace  string
	Tenant     string
	APIVersion string // group/version of the composition object
	Kind       string
	Created    time.Time
	Deleting   *time.Time
	// Fields holds the spec fields that the platform program selectors name, and nothing else of the spec.
	Fields map[string]string
	// Access is nil when the composition publishes no usable status.childAccess.
	Access *ChildAccess
}

// Parent is what the reader reads from the parent cluster.
type Parent interface {
	// Children lists the SelfserviceKrateo compositions of every served version, with and
	// without status.childAccess. unlabelled holds the UIDs of the compositions the listing saw whose namespace carries no tenant label at
	// this moment: they are not children now, but a child the reader already knows may be among them (its label is momentarily gone), and
	// that is not a removal.
	Children(ctx context.Context) (children []Child, unlabelled []string, err error)
	// MeterDefinitions lists the valid definitions; invalid counts the ones skipped.
	MeterDefinitions(ctx context.Context) (defs []MeterDefinition, invalid int, err error)
	// SetMeterStatus merge-patches status.childrenWatched and status.objectsObserved of one
	// MeterDefinition on its status subresource. It touches no other field: the conditions are
	// showback's.
	SetMeterStatus(ctx context.Context, name string, childrenWatched, objectsObserved int) error
	// KindMap reads the blueprint records. unreadable names the blueprints whose record exists but cannot be read right now (their Kind is
	// unknown, not gone): the reader keeps what it knew of them.
	KindMap(ctx context.Context) (kinds map[string]KindEntry, unreadable []string, err error)
	// Kubeconfig reads one key of one Secret by name. ErrNoCredential when it is not there.
	Kubeconfig(ctx context.Context, namespace string, ref SecretRef) ([]byte, error)
}

// KindEntry is what a composition Kind resolves to.
type KindEntry struct {
	Blueprint string
	Adapter   bool
}

// ErrNoCredential: the Secret, or its key, is not there.
var ErrNoCredential = errors.New("no credential")

func noCred(format string, a ...any) error {
	return fmt.Errorf("%w: %s", ErrNoCredential, fmt.Sprintf(format, a...))
}
