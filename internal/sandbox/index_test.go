package sandbox

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

func TestKubeRecordsOffReadsNone(t *testing.T) {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: blueprintindex.RecordPrefix + "bpx", Namespace: blueprintindex.Namespace}}
	for off, want := range map[bool]int{false: 1, true: 0} {
		got, err := (&Kube{Reader: fake.NewClientBuilder().WithObjects(cm.DeepCopy()).Build(), IndexOff: off}).Records(context.Background())
		if err != nil || len(got) != want {
			t.Errorf("off=%v: %d records (want %d), %v", off, len(got), want, err)
		}
	}
}
