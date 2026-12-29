package childreader

import (
	"context"
	"errors"
	"testing"
	
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestRecordsOffAreNeverRead(t *testing.T) {
	for _, off := range []bool{false, true} {
		cs := kubefake.NewSimpleClientset()
		asked := 0
		cs.PrependReactor("list", "configmaps", func(clienttesting.Action) (bool, runtime.Object, error) {
			asked++
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "", errors.New("no"))
		})
		kinds, _, err := (&KubeParent{CS: cs, RecordsOff: off}).KindMap(context.Background())
		if off && (err != nil || asked != 0 || len(kinds) != 0) {
			t.Errorf("off: err %v, asked %d, kinds %v", err, asked, kinds)
		}
		if !off && (err == nil || asked != 1) {
			t.Errorf("on: err %v, asked %d", err, asked)
		}
	}
}
