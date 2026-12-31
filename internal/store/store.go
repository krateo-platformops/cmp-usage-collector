// Package store keeps the read-only Keystone reader credential of every OpenStack installation
// in the PARENT, in one dedicated namespace that holds nothing else (docs/design.md, "Where the
// reader credential lives").
//
// The collector writes it at bootstrap and rotation and reads it every collection. Routine
// collections therefore never read a child kubeconfig: the kubeconfig (the child's
// kubernetes-super-admin) is read only to reach the admin openrc when the reader must be
// (re)created. The admin openrc is never stored.
//
// One Secret per installation, named from a hash of (host namespace, vcluster, installation
// namespace), with the three values as annotations. A Secret whose annotations do not name the
// installation it was looked up for is treated as missing, so a hash collision can only cost a
// bootstrap, never hand one installation another's credential.
package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	// ErrMissing: no stored credential for this installation (bootstrap it).
	ErrMissing = errors.New("reader credential not stored")
	// ErrUnavailable: the store could not be read or written (never a reason to bootstrap:
	// reading the admin openrc on every store outage would undo the point of the reader).
	ErrUnavailable = errors.New("reader credential store unavailable")
)

// Labels and annotations on every stored credential.
const (
	LabelManagedBy = "app.kubernetes.io/managed-by"
	ManagedByValue = "cmp-usage-collector"
	LabelComponent = "app.kubernetes.io/component"
	ComponentValue = "reader-credential"
	AnnHostNS      = "cmp.krateo.io/host-namespace"
	AnnVCluster    = "cmp.krateo.io/vcluster"
	AnnInstallNS   = "cmp.krateo.io/install-namespace"
	namePrefix     = "cuc-reader-"
	fieldManager   = "cmp-usage-collector"
)

// Key identifies one OpenStack installation: its child's host namespace and vcluster, and the
// namespace inside the child it runs in.
type Key struct {
	HostNamespace, VCluster, InstallNamespace string
}

// Name is the stored Secret's name for k: a fixed prefix and 20 hex characters of a SHA-256 of
// the three parts (31 characters, a valid name whatever the parts are).
func Name(k Key) string {
	h := sha256.Sum256([]byte(k.HostNamespace + "\x00" + k.VCluster + "\x00" + k.InstallNamespace))
	return namePrefix + hex.EncodeToString(h[:10])
}

func (k Key) annotations() map[string]string {
	return map[string]string{AnnHostNS: k.HostNamespace, AnnVCluster: k.VCluster, AnnInstallNS: k.InstallNamespace}
}

func (k Key) matches(ann map[string]string) bool {
	return ann[AnnHostNS] == k.HostNamespace && ann[AnnVCluster] == k.VCluster && ann[AnnInstallNS] == k.InstallNamespace
}

// Store is where the reader credentials live.
type Store interface {
	// Get returns the credential's data and annotations, ErrMissing, or ErrUnavailable.
	Get(ctx context.Context, k Key) (data map[string][]byte, annotations map[string]string, err error)
	// Put creates or replaces the credential. ann is merged over the identity annotations.
	Put(ctx context.Context, k Key, data map[string][]byte, ann map[string]string) error
	// Annotate sets annotations on a stored credential without touching the credential.
	Annotate(ctx context.Context, k Key, ann map[string]string) error
}

// SecretStore keeps the credentials as Secrets in Namespace. Reader must be uncached (the
// manager's APIReader): the collector holds no list or watch on Secrets.
type SecretStore struct {
	Reader    client.Reader
	Writer    client.Client
	Namespace string
}

// Get implements Store.
func (s *SecretStore) Get(ctx context.Context, k Key) (map[string][]byte, map[string]string, error) {
	var sec corev1.Secret
	name := Name(k)
	if err := s.Reader.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: name}, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil, fmt.Errorf("%w: %s/%s", ErrMissing, s.Namespace, name)
		}
		return nil, nil, fmt.Errorf("%w: read %s/%s: %v", ErrUnavailable, s.Namespace, name, err)
	}
	if !k.matches(sec.Annotations) {
		clear(sec.Data)
		return nil, nil, fmt.Errorf("%w: %s/%s belongs to another installation", ErrMissing, s.Namespace, name)
	}
	return sec.Data, sec.Annotations, nil
}

// Put implements Store.
func (s *SecretStore) Put(ctx context.Context, k Key, data map[string][]byte, ann map[string]string) error {
	name := Name(k)
	annotations := k.annotations()
	for a, v := range ann {
		annotations[a] = v
	}
	labels := map[string]string{LabelManagedBy: ManagedByValue, LabelComponent: ComponentValue}
	want := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: s.Namespace, Annotations: annotations, Labels: labels},
		Type:       corev1.SecretTypeOpaque,
		Data:       data,
	}
	err := s.Writer.Create(ctx, want, client.FieldOwner(fieldManager))
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("%w: create %s/%s: %v", ErrUnavailable, s.Namespace, name, err)
	}
	var cur corev1.Secret
	if err := s.Reader.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: name}, &cur); err != nil {
		return fmt.Errorf("%w: read %s/%s: %v", ErrUnavailable, s.Namespace, name, err)
	}
	clear(cur.Data)
	cur.Data, cur.StringData = data, nil
	if cur.Annotations == nil {
		cur.Annotations = map[string]string{}
	}
	for a, v := range annotations {
		cur.Annotations[a] = v
	}
	if cur.Labels == nil {
		cur.Labels = map[string]string{}
	}
	for l, v := range labels {
		cur.Labels[l] = v
	}
	if err := s.Writer.Update(ctx, &cur, client.FieldOwner(fieldManager)); err != nil {
		return fmt.Errorf("%w: update %s/%s: %v", ErrUnavailable, s.Namespace, name, err)
	}
	return nil
}

// Annotate implements Store. A credential replaced meanwhile makes the update fail (ErrUnavailable), never the other way round.
func (s *SecretStore) Annotate(ctx context.Context, k Key, ann map[string]string) error {
	name := Name(k)
	var cur corev1.Secret
	if err := s.Reader.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: name}, &cur); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("%w: %s/%s", ErrMissing, s.Namespace, name)
		}
		return fmt.Errorf("%w: read %s/%s: %v", ErrUnavailable, s.Namespace, name, err)
	}
	defer clear(cur.Data)
	if !k.matches(cur.Annotations) {
		return fmt.Errorf("%w: %s/%s belongs to another installation", ErrMissing, s.Namespace, name)
	}
	for a, v := range ann {
		cur.Annotations[a] = v
	}
	if err := s.Writer.Update(ctx, &cur, client.FieldOwner(fieldManager)); err != nil {
		return fmt.Errorf("%w: update %s/%s: %v", ErrUnavailable, s.Namespace, name, err)
	}
	return nil
}
