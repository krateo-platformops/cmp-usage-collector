package store

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ErrConflict: somebody else wrote the windows since they were read. Read them again.
var ErrConflict = errors.New("the stored windows were written by another process")

const (
	windowsPrefix         = "cuc-windows-"
	windowsKey            = "windows"
	ComponentValueWindows = "usage-windows"
)

// Windows is where the usage windows that wait to be sent live, one object per installation, apart from its credential. The content is
// opaque here. rev names the version read ("" = there was none) and has to be given back: of two writers one gets ErrConflict.
type Windows interface {
	LoadWindows(ctx context.Context, k Key) (data []byte, rev string, err error)
	SaveWindows(ctx context.Context, k Key, data []byte, rev string) (newRev string, err error)
}

// WindowsName is the name of the Secret that holds k's windows.
func WindowsName(k Key) string { return windowsPrefix + Name(k)[len(namePrefix):] }

// LoadWindows implements Windows. Nothing stored is no error.
func (s *SecretStore) LoadWindows(ctx context.Context, k Key) ([]byte, string, error) {
	name := WindowsName(k)
	var sec corev1.Secret
	if err := s.Reader.Get(ctx, types.NamespacedName{Namespace: s.Namespace, Name: name}, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, "", nil
		}
		return nil, "", fmt.Errorf("%w: read %s/%s: %v", ErrUnavailable, s.Namespace, name, err)
	}
	if !k.matches(sec.Annotations) {
		return nil, "", fmt.Errorf("%w: %s/%s belongs to another installation", ErrUnavailable, s.Namespace, name)
	}
	return sec.Data[windowsKey], sec.ResourceVersion, nil
}

// SaveWindows implements Windows.
func (s *SecretStore) SaveWindows(ctx context.Context, k Key, data []byte, rev string) (string, error) {
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: WindowsName(k), Namespace: s.Namespace, ResourceVersion: rev, Annotations: k.annotations(),
			Labels: map[string]string{LabelManagedBy: ManagedByValue, LabelComponent: ComponentValueWindows}},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{windowsKey: data},
	}
	var err error
	if rev == "" {
		err = s.Writer.Create(ctx, sec, client.FieldOwner(fieldManager))
	} else {
		err = s.Writer.Update(ctx, sec, client.FieldOwner(fieldManager))
	}
	switch {
	case err == nil:
		return sec.ResourceVersion, nil
	case apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err) || (rev != "" && apierrors.IsNotFound(err)):
		return "", fmt.Errorf("%w: %s/%s", ErrConflict, s.Namespace, sec.Name)
	}
	return "", fmt.Errorf("%w: write %s/%s: %v", ErrUnavailable, s.Namespace, sec.Name, err)
}
