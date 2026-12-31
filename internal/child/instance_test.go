package child_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
)

const uid = "a11ce000-0000-4000-8000-000000000001"

var openstacks = schema.GroupResource{Group: "composition.krateo.io", Resource: "openstacks"}

// compositionAPI serves two versions of the kind; code answers instead for a path prefix.
type compositionAPI struct {
	code   map[string]int
	accept string
	events []corev1.Event
	uid    string
}

func (a *compositionAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	reply := func(code int, v any) { w.WriteHeader(code); _ = json.NewEncoder(w).Encode(v) }
	for p, c := range a.code {
		if strings.HasPrefix(r.URL.Path, p) {
			reply(c, metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: "Failure", Code: int32(c),
				Reason: map[int]metav1.StatusReason{403: metav1.StatusReasonForbidden, 404: metav1.StatusReasonNotFound, 409: metav1.StatusReasonAlreadyExists}[c]})
			return
		}
	}
	switch r.URL.Path {
	case "/apis/composition.krateo.io":
		reply(200, metav1.APIGroup{Name: openstacks.Group, Versions: []metav1.GroupVersionForDiscovery{{Version: "v0-1-0"}, {Version: "v0-2-0"}, {Version: "v0-3-0"}}})
	case "/apis/composition.krateo.io/v0-1-0":
		reply(200, metav1.APIResourceList{APIResources: []metav1.APIResource{{Name: "others", Kind: "Other"}}})
	case "/apis/composition.krateo.io/v0-2-0", "/apis/composition.krateo.io/v0-3-0":
		reply(200, metav1.APIResourceList{APIResources: []metav1.APIResource{{Name: "openstacks", Kind: "Openstack"}}})
	case "/apis/composition.krateo.io/v0-2-0/namespaces/openstack/openstacks":
		a.accept = r.Header.Get("Accept")
		reply(200, map[string]any{"items": []any{map[string]any{"metadata": map[string]any{"name": "os", "uid": a.uid, "labels": map[string]string{"krateo.io/composition-version": "v0-3-0"}}}}})
	case "/api/v1/namespaces/openstack/events":
		var e corev1.Event
		_ = json.NewDecoder(r.Body).Decode(&e)
		a.events = append(a.events, e)
		reply(201, e)
	default:
		reply(404, metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: "Failure", Reason: metav1.StatusReasonNotFound, Code: 404})
	}
}

func openAPI(t *testing.T, a *compositionAPI) child.Session {
	t.Helper()
	srv := httptest.NewTLSServer(a)
	t.Cleanup(srv.Close)
	s, err := opener(srv, kcSecret(kubeconfig(t, srv, "tok"))).Open(context.Background(), ch)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestInstanceIsReadByItsMetadataOnly(t *testing.T) {
	a := &compositionAPI{uid: uid}
	s := openAPI(t, a)
	got, err := s.Instances(context.Background(), "openstack", openstacks)
	want := child.Instance{APIVersion: "composition.krateo.io/v0-3-0", Kind: "Openstack", Namespace: "openstack", Name: "os", UID: uid}
	if err != nil || len(got) != 1 || got[0] != want {
		t.Fatalf("%+v %v", got, err)
	}
	if !strings.Contains(a.accept, "PartialObjectMetadataList") {
		t.Fatalf("the whole object was asked for: %q", a.accept)
	}
	if err := s.CreateEvent(context.Background(), child.Event{Instance: got[0], Name: "e1", Warning: true, Reason: "R", Message: "m", Time: time.Unix(1, 0)}); err != nil {
		t.Fatal(err)
	}
	e := a.events[0]
	if o := e.InvolvedObject; string(o.UID) != uid || o.Kind != "Openstack" || o.APIVersion != want.APIVersion || o.Name != "os" || o.Namespace != "openstack" || e.Type != "Warning" || e.Reason != "R" {
		t.Fatalf("%+v", e)
	}
}

func TestInstanceAnswersAreToldApart(t *testing.T) {
	list := "/apis/composition.krateo.io/v0-2-0/namespaces"
	for name, c := range map[string]struct {
		api  *compositionAPI
		want error
	}{
		"no group":           {&compositionAPI{code: map[string]int{"/apis/composition.krateo.io": 404}}, nil},
		"group refused":      {&compositionAPI{code: map[string]int{"/apis/composition.krateo.io": 403}}, child.ErrForbidden},
		"list refused":       {&compositionAPI{code: map[string]int{list: 403}}, child.ErrForbidden},
		"list broken":        {&compositionAPI{code: map[string]int{list: 500}}, child.ErrChildUnreachable},
		"uid that is no uid": {&compositionAPI{uid: "x' OR 1"}, child.ErrChildUnreachable},
	} {
		got, err := openAPI(t, c.api).Instances(context.Background(), "openstack", openstacks)
		if len(got) != 0 || !errors.Is(err, c.want) {
			t.Errorf("%s: %v %v, want %v", name, got, err, c.want)
		}
	}
	ev := "/api/v1/namespaces/openstack/events"
	for code, want := range map[int]error{403: child.ErrForbidden, 409: nil, 500: child.ErrChildUnreachable} {
		err := openAPI(t, &compositionAPI{code: map[string]int{ev: code}}).CreateEvent(context.Background(), child.Event{Instance: child.Instance{Namespace: "openstack"}, Name: "e"})
		if !errors.Is(err, want) {
			t.Errorf("event %d: %v, want %v", code, err, want)
		}
	}
}
