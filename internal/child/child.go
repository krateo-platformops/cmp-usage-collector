// Package child is the collector's access to a tenant child's API server, through the
// kubeconfig vcluster writes into the host namespace (Secret vc-<vcluster>), dialled at the
// vcluster Service in that namespace.
//
// Inside the child it reads exactly one Secret of an OpenStack installation's namespace, the
// OpenStack-Helm admin openrc (only to bootstrap or rotate the reader), and the metadata of the
// blueprint instance the installation belongs to. It writes one thing: Events about that instance,
// when a condition starts, changes or ends. A child is opened only for these; the reader
// credential itself lives in the parent (package store), so routine collections never read the
// kubeconfig. Everything stays in memory: nothing is cached across
// collections, written to disk or logged.
package child

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

// Reasons the child could not be used. The collector reports them as distinct failure
// reasons, so "the child is down" and "a Secret is missing" never look alike.
var (
	ErrKubeconfigMissing = errors.New("child kubeconfig Secret missing")
	ErrChildUnreachable  = errors.New("child API server unreachable")
	ErrSecretMissing     = errors.New("Secret missing in the child")
	// ErrForbidden: the child's API answered and refused the call. It is never asked with another credential.
	ErrForbidden = errors.New("refused by the child")
)

// Session is one collection's access to one child.
type Session interface {
	// GetSecret returns the Secret's data and annotations, or ErrSecretMissing.
	GetSecret(ctx context.Context, namespace, name string) (data map[string][]byte, annotations map[string]string, err error)
	// Instances lists the blueprint instances of a kind in a namespace: metadata only, never their spec.
	Instances(ctx context.Context, namespace string, gr schema.GroupResource) ([]Instance, error)
	// CreateEvent writes one Event about an instance. An Event that exists already is no error; ErrForbidden when the credential may not.
	CreateEvent(ctx context.Context, e Event) error
}

// Opener opens a Session on a child.
type Opener interface {
	Open(ctx context.Context, ch discovery.Child) (Session, error)
}

// KubeconfigOpener opens sessions through the vcluster kubeconfig.
type KubeconfigOpener struct {
	// Parent must be an uncached reader (the manager's APIReader): a cached Get would start a
	// cluster-wide Secret watch, and the collector holds `get` on Secrets only.
	Parent client.Reader
	// KubeconfigSecretPrefix: vcluster names it vc-<vcluster>; KubeconfigKey: config.
	KubeconfigSecretPrefix string
	KubeconfigKey          string
	Timeout                time.Duration
	// HostOverride replaces the API server address (tests only).
	HostOverride func(ch discovery.Child) (host, serverName string)
}

// Open implements Opener.
func (o *KubeconfigOpener) Open(ctx context.Context, ch discovery.Child) (Session, error) {
	var kc corev1.Secret
	name := o.KubeconfigSecretPrefix + ch.VCluster
	if err := o.Parent.Get(ctx, types.NamespacedName{Namespace: ch.HostNamespace, Name: name}, &kc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w: %s/%s", ErrKubeconfigMissing, ch.HostNamespace, name)
		}
		return nil, fmt.Errorf("%w: read %s/%s: %v", ErrKubeconfigMissing, ch.HostNamespace, name, err)
	}
	raw := kc.Data[o.KubeconfigKey]
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: %s/%s has no key %q", ErrKubeconfigMissing, ch.HostNamespace, name, o.KubeconfigKey)
	}
	cfg, err := clientcmd.RESTConfigFromKubeConfig(raw)
	clear(kc.Data)
	if err != nil {
		return nil, fmt.Errorf("%w: %s/%s: unparseable kubeconfig", ErrKubeconfigMissing, ch.HostNamespace, name)
	}
	// The kubeconfig names https://localhost:8443 (the syncer's own view). From the parent the
	// API server is the vcluster Service; its certificate carries <vcluster>.<namespace>.
	host, serverName := ch.APIServer()
	if o.HostOverride != nil {
		host, serverName = o.HostOverride(ch)
	}
	cfg.Host = host
	cfg.TLSClientConfig.ServerName = serverName
	cfg.Timeout = o.Timeout
	cfg.UserAgent = "cmp-usage-collector"
	// JSON on the wire: one Secret per call, and the request bodies stay inspectable.
	cfg.ContentType = "application/json"
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrChildUnreachable, err)
	}
	return &session{cs: cs}, nil
}

type session struct{ cs kubernetes.Interface }

func classify(err error, ns, name string) error {
	switch {
	case apierrors.IsNotFound(err):
		return fmt.Errorf("%w: %s/%s", ErrSecretMissing, ns, name)
	case apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err):
		return fmt.Errorf("%w: refused: %v", ErrChildUnreachable, err)
	default:
		return fmt.Errorf("%w: %v", ErrChildUnreachable, err)
	}
}

func (s *session) GetSecret(ctx context.Context, ns, name string) (map[string][]byte, map[string]string, error) {
	sec, err := s.cs.CoreV1().Secrets(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, nil, classify(err, ns, name)
	}
	return sec.Data, sec.Annotations, nil
}
