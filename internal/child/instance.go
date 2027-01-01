package child

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// Instance is a blueprint instance in the child, by its metadata.
type Instance struct {
	APIVersion, Kind, Namespace, Name, UID string
}

// Event is what is reported about an instance. Message is plain text and holds no value a tenant wrote.
type Event struct {
	Instance Instance
	Name     string
	Warning  bool
	Reason   string
	Message  string
	Time     time.Time
}

const (
	component = "cmp-usage-collector"
	// compositionVersionLabel is the version an instance was created at; every other served version shows the same object.
	compositionVersionLabel = "krateo.io/composition-version"
	metadataOnly            = "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1"
)

var uidRe = regexp.MustCompile(`^[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)

func (s *session) raw(ctx context.Context, accept string, into any, path ...string) error {
	req := s.cs.Discovery().RESTClient().Get().AbsPath(path...)
	if accept != "" {
		req = req.SetHeader("Accept", accept)
	}
	b, err := req.DoRaw(ctx)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, into)
}

func answered(err error, what string) error {
	if apierrors.IsForbidden(err) {
		return fmt.Errorf("%w: %s", ErrForbidden, what)
	}
	return fmt.Errorf("%w: %s: %v", ErrChildUnreachable, what, err)
}

// Instances implements Session. A group, kind or namespace the child does not have is an empty list. Any served version lists every
// object of the kind, so the first version that serves it is used.
func (s *session) Instances(ctx context.Context, ns string, gr schema.GroupResource) ([]Instance, error) {
	var group metav1.APIGroup
	if err := s.raw(ctx, "", &group, "/apis", gr.Group); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, answered(err, "discover "+gr.Group)
	}
	served := map[string]bool{}
	kind, listed := "", ""
	for _, v := range group.Versions {
		var rl metav1.APIResourceList
		if err := s.raw(ctx, "", &rl, "/apis", gr.Group, v.Version); err != nil {
			if apierrors.IsNotFound(err) {
				continue // removed since the group was read
			}
			return nil, answered(err, "discover "+gr.Group+"/"+v.Version)
		}
		for _, r := range rl.APIResources {
			if r.Name == gr.Resource {
				served[v.Version] = true
				if listed == "" {
					kind, listed = r.Kind, v.Version
				}
			}
		}
	}
	if listed == "" {
		return nil, nil
	}
	var list metav1.PartialObjectMetadataList
	if err := s.raw(ctx, metadataOnly, &list, "/apis", gr.Group, listed, "namespaces", ns, gr.Resource); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, answered(err, "list "+gr.String())
	}
	out := make([]Instance, 0, len(list.Items))
	for _, it := range list.Items {
		if !uidRe.MatchString(string(it.UID)) {
			return nil, fmt.Errorf("%w: an object of %s has no usable uid", ErrChildUnreachable, gr.String())
		}
		v := listed
		if own := it.Labels[compositionVersionLabel]; served[own] {
			v = own
		}
		out = append(out, Instance{APIVersion: gr.Group + "/" + v, Kind: kind, Namespace: ns, Name: it.Name, UID: string(it.UID)})
	}
	return out, nil
}

// CreateEvent implements Session.
func (s *session) CreateEvent(ctx context.Context, e Event) error {
	typ := corev1.EventTypeNormal
	if e.Warning {
		typ = corev1.EventTypeWarning
	}
	at := metav1.NewTime(e.Time.UTC())
	ev := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Name: e.Name, Namespace: e.Instance.Namespace},
		InvolvedObject: corev1.ObjectReference{APIVersion: e.Instance.APIVersion, Kind: e.Instance.Kind, Namespace: e.Instance.Namespace,
			Name: e.Instance.Name, UID: types.UID(e.Instance.UID)},
		Type: typ, Reason: e.Reason, Message: e.Message, Count: 1, FirstTimestamp: at, LastTimestamp: at,
		Source: corev1.EventSource{Component: component}, ReportingController: component,
	}
	_, err := s.cs.CoreV1().Events(e.Instance.Namespace).Create(ctx, ev, metav1.CreateOptions{FieldManager: component})
	if err == nil || apierrors.IsAlreadyExists(err) {
		return nil
	}
	return answered(err, "create events")
}
