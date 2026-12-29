package childreader

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// fakeAPI is one child.
type fakeAPI struct {
	mu          sync.Mutex
	pods        []corev1.Pod
	pvcs        []corev1.PersistentVolumeClaim
	comps       []unstructured.Unstructured
	objs        map[string][]unstructured.Unstructured // by "group/kind"
	notServed   map[string]bool
	usage       map[string]PodUsage
	metricsOn   bool
	err         error            // returned by every list
	errKind     map[string]error // returned for one kind
	metricsErr  error
	calls       int
	maxInFlight int
	inFlight    int
	delay       time.Duration
}

func (f *fakeAPI) enter() func() {
	f.mu.Lock()
	f.calls++
	f.inFlight++
	if f.inFlight > f.maxInFlight {
		f.maxInFlight = f.inFlight
	}
	if g := globalIn.Add(1); g > globalMax.Load() {
		globalMax.Store(g)
	}
	d := f.delay
	f.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
	return func() { globalIn.Add(-1); f.mu.Lock(); f.inFlight--; f.mu.Unlock() }
}

func (f *fakeAPI) Pods(context.Context) ([]corev1.Pod, error) {
	defer f.enter()()
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pods, f.err
}
func (f *fakeAPI) PVCs(context.Context) ([]corev1.PersistentVolumeClaim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pvcs, f.err
}
func (f *fakeAPI) Compositions(context.Context) ([]unstructured.Unstructured, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.comps, f.err
}
func (f *fakeAPI) Objects(_ context.Context, group, kind string) ([]unstructured.Unstructured, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := group + "/" + kind
	if e := f.errKind[k]; e != nil {
		return nil, e
	}
	if f.notServed[k] {
		return nil, ErrKindNotServed
	}
	return f.objs[k], nil
}
func (f *fakeAPI) MetricsServed(context.Context) bool { return f.metricsOn }
func (f *fakeAPI) PodMetrics(context.Context) (map[string]PodUsage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.metricsErr != nil {
		return nil, f.metricsErr
	}
	return f.usage, nil
}

type fakeParent struct {
	mu       sync.Mutex
	children []Child
	childErr error
	defs     []MeterDefinition
	kinds    map[string]KindEntry
	kindsErr error
	unread   []string          // blueprints whose record exists but cannot be read now
	unlab    []string          // UIDs listed without a tenant label
	secrets  map[string][]byte // "ns/name" -> kubeconfig
	reads    int
	patches  []statusPatch
	patchErr error
}

type statusPatch struct {
	name              string
	watched, observed int
}

func (p *fakeParent) SetMeterStatus(_ context.Context, name string, w, o int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.patchErr != nil {
		return p.patchErr
	}
	p.patches = append(p.patches, statusPatch{name, w, o})
	return nil
}

func (p *fakeParent) patchesOf(name string) []statusPatch {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []statusPatch
	for _, x := range p.patches {
		if x.name == name {
			out = append(out, x)
		}
	}
	return out
}

func (p *fakeParent) Children(context.Context) ([]Child, []string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Child(nil), p.children...), append([]string(nil), p.unlab...), p.childErr
}
func (p *fakeParent) MeterDefinitions(context.Context) ([]MeterDefinition, int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.defs, 0, nil
}
func (p *fakeParent) KindMap(context.Context) (map[string]KindEntry, []string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.kindsErr != nil {
		return nil, nil, p.kindsErr
	}
	return p.kinds, append([]string(nil), p.unread...), nil
}
func (p *fakeParent) Kubeconfig(_ context.Context, ns string, ref SecretRef) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reads++
	b, ok := p.secrets[ns+"/"+ref.Name]
	if !ok {
		return nil, noCred("missing")
	}
	return append([]byte(nil), b...), nil
}

// fakeOpener hands out APIs by the kubeconfig content.
type fakeOpener struct {
	mu    sync.Mutex
	apis  map[string]*fakeAPI
	opens int
}

func (o *fakeOpener) Open(kc []byte) (ChildAPI, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.opens++
	a, ok := o.apis[string(kc)]
	if !ok {
		return nil, errors.New("unknown kubeconfig")
	}
	return a, nil
}

type fakeSink struct {
	mu          sync.Mutex
	usage       []showback.UsageRecord
	revs        []showback.ResourceRevision
	observed    []showback.ObservedRow
	hbs         []showback.Heartbeat
	rosters     []showback.Roster
	open        map[string][]showback.ResourceRevision // by tenant
	failUsage   error
	failOpen    error
	samples     []showback.SampleRow
	failSamples error
}

func (s *fakeSink) Post(_ context.Context, r []showback.UsageRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failUsage != nil {
		return s.failUsage
	}
	s.usage = append(s.usage, r...)
	return nil
}
func (s *fakeSink) PostResources(_ context.Context, r []showback.ResourceRevision) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revs = append(s.revs, r...)
	return nil
}
func (s *fakeSink) PostObserved(_ context.Context, r []showback.ObservedRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observed = append(s.observed, r...)
	return nil
}
func (s *fakeSink) PostSamples(_ context.Context, r []showback.SampleRow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failSamples != nil {
		return s.failSamples
	}
	s.samples = append(s.samples, r...)
	return nil
}
func (s *fakeSink) PostHeartbeat(_ context.Context, h showback.Heartbeat) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hbs = append(s.hbs, h)
	return nil
}
func (s *fakeSink) PostRoster(_ context.Context, ro showback.Roster) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rosters = append(s.rosters, ro)
	return nil
}
func (s *fakeSink) OpenResources(_ context.Context, tenant string) ([]showback.ResourceRevision, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.open[tenant], s.failOpen
}

func (s *fakeSink) heartbeats(feed, status string) []showback.Heartbeat {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []showback.Heartbeat
	for _, h := range s.hbs {
		if h.Feed == feed && h.Status == status {
			out = append(out, h)
		}
	}
	return out
}

type env struct {
	t      *testing.T
	r      *Reader
	parent *fakeParent
	open   *fakeOpener
	sink   *fakeSink
	now    time.Time
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{t: t, now: t0.Add(30 * time.Second)}
	e.parent = &fakeParent{secrets: map[string][]byte{}, kinds: map[string]KindEntry{}}
	e.open = &fakeOpener{apis: map[string]*fakeAPI{}}
	e.sink = &fakeSink{open: map[string][]showback.ResourceRevision{}}
	e.r = &Reader{
		Cfg:    Config{Org: "org", Poll: time.Minute, Refresh: time.Minute, Concurrency: 4, Window: 5 * time.Minute, Grace: 30 * time.Second, MaxLate: 10 * time.Minute, UseFigures: UseBill},
		Parent: e.parent, Open: e.open, Sink: e.sink, Log: logr.Discard(), Metrics: NewMetrics(nil),
		Now: func() time.Time { return e.now },
	}
	return e
}

// addChild registers a child with a credential and an API.
func (e *env) addChild(uid, tenant string) *fakeAPI {
	ns := "tenant-" + tenant
	kc := "kubeconfig-" + uid
	api := &fakeAPI{objs: map[string][]unstructured.Unstructured{}, notServed: map[string]bool{}, errKind: map[string]error{}}
	e.open.apis[kc] = api
	e.parent.secrets[ns+"/"+uid+"-reader"] = []byte(kc)
	e.parent.children = append(e.parent.children, Child{
		UID: uid, Name: "sk-" + tenant, Namespace: ns, Tenant: tenant, APIVersion: "composition.krateo.io/v0-2-1", Kind: "SelfserviceKrateo",
		Created: t0.Add(-24 * time.Hour),
		Access:  &ChildAccess{Version: "v1", SecretRef: SecretRef{Name: uid + "-reader", Key: "kubeconfig"}, Identity: "showback-reader"},
	})
	return api
}

// minute advances the clock and runs one step, waiting for the polls.
func (e *env) minute() {
	e.now = e.now.Add(time.Minute)
	e.r.Step(context.Background())
	e.r.Wait()
}

func pod(ns, name string, labels map[string]string, cpu, mem string, start time.Time) corev1.Pod {
	st := metav1.NewTime(start)
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(ns + "-" + name), Labels: labels},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &st},
	}
}

func composition(kind, name, uid, version string) unstructured.Unstructured {
	return unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "composition.krateo.io/" + version, "kind": kind,
		"metadata": map[string]any{"name": name, "namespace": "apps", "uid": uid, "creationTimestamp": t0.Add(-time.Hour).Format(time.RFC3339)},
	}}
}

func managed(group, kind, name, uid, comp string, spec map[string]any) unstructured.Unstructured {
	labels := map[string]any{}
	if comp != "" {
		labels[CompositionIDLabel] = comp
	}
	return unstructured.Unstructured{Object: map[string]any{
		"apiVersion": group + "/v1", "kind": kind,
		"metadata": map[string]any{"name": name, "namespace": "apps", "uid": uid, "creationTimestamp": t0.Add(-time.Hour).Format(time.RFC3339), "labels": labels},
		"spec":     spec,
	}}
}

var (
	ctxBG     = context.Background()
	globalIn  atomic.Int32
	globalMax atomic.Int32
)

// rotatingParent returns the old credential for the first `after` reads, then `next`.
type rotatingParent struct {
	*fakeParent
	after int
	next  []byte
	n     int
}

func (p *rotatingParent) Kubeconfig(ctx context.Context, ns string, ref SecretRef) ([]byte, error) {
	p.n++
	if p.n > p.after {
		return append([]byte(nil), p.next...), nil
	}
	return p.fakeParent.Kubeconfig(ctx, ns, ref)
}

func isNoCred(err error) bool { return errors.Is(err, ErrNoCredential) }

func notFound() error {
	return apierrors.NewNotFound(schema.GroupResource{Group: "showback.krateo.io", Resource: "meterdefinitions"}, "")
}
