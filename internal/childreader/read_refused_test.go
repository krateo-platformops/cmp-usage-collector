package childreader

import (
	"context"
	"errors"
	"strings"
	"testing"
	
	"github.com/go-logr/logr/funcr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestARefusingChildIsSaidAndAnUnreachableOneIsNot(t *testing.T) {
	forbidden := apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("no"))
	for name, c := range map[string]struct {
		err  error
		want bool
	}{
		"forbidden":    {forbidden, true},
		"unauthorized": {apierrors.NewUnauthorized("expired"), true},
		"unreachable":  {errors.New("dial tcp: i/o timeout"), false},
		"readable":     {nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			var lines []string
			e.r.Log = funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{})
			e.addChild("uid-1", "alice").err = c.err
			e.r.Step(context.Background())
			e.r.Wait()
			if got := strings.Contains(strings.Join(lines, "\n"), ReadRefusedMarker); got != c.want {
				t.Errorf("marker %v, want %v: %v", got, c.want, lines)
			}
		})
	}
}
