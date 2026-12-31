package store_test

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

func TestWindowsAreApartFromTheCredentialAndOneWriterWins(t *testing.T) {
	s, c := newStore()
	ctx := context.Background()
	if err := s.Put(ctx, alice, map[string][]byte{"OS_PASSWORD": []byte("pw")}, nil); err != nil {
		t.Fatal(err)
	}
	if data, rev, err := s.LoadWindows(ctx, alice); err != nil || rev != "" || data != nil {
		t.Fatalf("nothing stored yet: %q %q %v", data, rev, err)
	}
	rev, err := s.SaveWindows(ctx, alice, []byte("one"), "")
	if err != nil || rev == "" {
		t.Fatal(rev, err)
	}
	if _, err := s.SaveWindows(ctx, alice, []byte("late creator"), ""); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("two creators: %v", err)
	}
	rev2, err := s.SaveWindows(ctx, alice, []byte("two"), rev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveWindows(ctx, alice, []byte("stale"), rev); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("a stale writer: %v", err)
	}
	if data, r, err := s.LoadWindows(ctx, alice); err != nil || string(data) != "two" || r != rev2 {
		t.Fatalf("%q %q %v", data, r, err)
	}
	var cred, win corev1.Secret
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: store.Name(alice)}, &cred); err != nil || string(cred.Data["OS_PASSWORD"]) != "pw" || len(cred.Data) != 1 {
		t.Fatalf("credential touched: %v %v", len(cred.Data), err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: store.WindowsName(alice)}, &win); err != nil || len(win.Data) != 1 {
		t.Fatalf("windows: %v", err)
	}
}

func TestAnnotateKeepsTheCredential(t *testing.T) {
	s, _ := newStore()
	ctx := context.Background()
	if err := s.Annotate(ctx, alice, map[string]string{"a": "b"}); !errors.Is(err, store.ErrMissing) {
		t.Fatalf("nothing to annotate: %v", err)
	}
	if err := s.Put(ctx, alice, map[string][]byte{"OS_PASSWORD": []byte("pw")}, map[string]string{"x": "y"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Annotate(ctx, alice, map[string]string{"a": "b"}); err != nil {
		t.Fatal(err)
	}
	data, ann, err := s.Get(ctx, alice)
	if err != nil || string(data["OS_PASSWORD"]) != "pw" || ann["a"] != "b" || ann["x"] != "y" {
		t.Fatalf("%v %v %v", len(data), ann, err)
	}
}
