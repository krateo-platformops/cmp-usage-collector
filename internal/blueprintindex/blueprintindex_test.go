package blueprintindex

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const dg = "sha256:0000000000000000000000000000000000000000000000000000000000000001"

func rec(name string, data map[string]string) corev1.ConfigMap {
	return corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: RecordPrefix + name, Namespace: Namespace}, Data: data}
}

func TestKindOfMirrorsTheRolloutRule(t *testing.T) {
	for _, c := range []struct {
		url  string
		want string
		ok   bool
	}{
		{"oci://ghcr.io/o/web-app", "WebApp", true},
		{"oci://ghcr.io/o/snake_case-chart", "SnakeCaseChart", true},
		{"oci://ghcr.io/o/x", "X", true},
		{"https://example.com/chart", "", false},
		{"oci://ghcr.io/", "", false},
		{"", "", false},
	} {
		got, ok := KindOf(c.url)
		if got != c.want || ok != c.ok {
			t.Errorf("KindOf(%q) = %q,%v want %q,%v", c.url, got, ok, c.want, c.ok)
		}
	}
}

func TestParseRecord(t *testing.T) {
	cm := rec("a", map[string]string{KeyApproved: dg, KeyChartURL: "oci://r/x"})
	if r := ParseRecord(&cm); r.Approved != dg || r.Metering != ModeHost || !r.Valid {
		t.Fatalf("%+v", r)
	}
	cm = rec("a", map[string]string{KeyApproved: "nope", KeyApprovedMetering: "adapter"})
	if r := ParseRecord(&cm); r.Approved != "" || r.Metering != ModeAdapter || !r.Valid {
		t.Fatalf("%+v", r)
	}
	cm = rec("a", map[string]string{KeyApproved: dg, KeyApprovedMetering: "bogus"})
	if r := ParseRecord(&cm); r.Approved != "" || r.Valid {
		t.Fatalf("a record with an unknown metering mode must not be usable: %+v", r)
	}
}

func TestBuildKindMap(t *testing.T) {
	m := BuildKindMap([]corev1.ConfigMap{
		rec("web-app", map[string]string{KeyChartURL: "oci://r/web-app"}),
		rec("openstack", map[string]string{KeyChartURL: "oci://r/openstack", KeyApprovedMetering: "adapter"}),
		rec("dup-a", map[string]string{KeyChartURL: "oci://r/same"}),
		rec("dup-b", map[string]string{KeyChartURL: "oci://x/same"}),
		rec("bad", map[string]string{KeyChartURL: "http://nope"}),
		rec("Bad_Name", map[string]string{KeyChartURL: "oci://r/other"}),
		{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}},
	})
	if e := m["WebApp"]; e.Blueprint != "web-app" || e.Metering != ModeHost {
		t.Errorf("WebApp: %+v", e)
	}
	if e := m["Openstack"]; e.Blueprint != "openstack" || e.Metering != ModeAdapter {
		t.Errorf("Openstack: %+v", e)
	}
	if _, ok := m["Same"]; ok {
		t.Errorf("two blueprints with one Kind must both be dropped")
	}
	if len(m) != 2 {
		t.Errorf("unexpected entries: %+v", m)
	}
}

func TestUnreadableRecords(t *testing.T) {
	got := UnreadableRecords([]corev1.ConfigMap{
		rec("web-app", map[string]string{KeyChartURL: "oci://r/web-app"}),
		rec("rewriting", map[string]string{KeyChartURL: "oci://r/x", KeyApprovedMetering: "bogus"}), // not valid now
		rec("no-kind", map[string]string{KeyChartURL: "http://nope"}),                               // no Kind from its chart
		rec("dup-a", map[string]string{KeyChartURL: "oci://r/same"}),
		rec("dup-b", map[string]string{KeyChartURL: "oci://x/same"}), // a clash is a decision, not an unreadable record
		rec("Bad_Name", map[string]string{KeyChartURL: "oci://r/other"}),
		{ObjectMeta: metav1.ObjectMeta{Name: "unrelated"}},
	})
	if len(got) != 2 || got[0] != "no-kind" || got[1] != "rewriting" {
		t.Fatalf("%v", got)
	}
}
