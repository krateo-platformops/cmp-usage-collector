package childreader

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Platform programs: what runs FOR a child on the parent, in the namespace of the child's composition (whatever the platform runs
// there to provide it). They are found by label selectors the platform sets; with none set nothing on the parent is read. Their
// compute, disks and use figures are counted on the child's platform line. Nothing about them is stored or logged.

// Programs is one reading of the platform programs of a namespace.
type Programs struct {
	Pods []corev1.Pod
	PVCs []corev1.PersistentVolumeClaim
	// Shared is how many pods and claims were left out because another child's selectors match them too.
	Shared int
	// Usage is keyed "<namespace>/<pod>"; HaveUsage is false when the figures were not asked for or are not served.
	Usage     map[string]PodUsage
	HaveUsage bool
}

// ProgramLister is implemented by a Parent that can read platform programs (KubeParent). sets holds the selectors of every child
// of the namespace, the one asked for first: what more than one of them matches is counted for none, and only its number is said.
type ProgramLister interface {
	PlatformPrograms(ctx context.Context, namespace string, sets [][]string, withUse bool) (Programs, error)
}

// CompositionNamePlaceholder in a selector is replaced by the name of the child's composition, so that two platforms in one
// namespace each select their own programs.
const CompositionNamePlaceholder = "{compositionName}"

// ProgramsMissingMarker starts the log line of a snapshot that left platform programs out (a failed read, or programs matched for
// more than one child); the chart's alert matches it.
const ProgramsMissingMarker = "cmp.usage.platform_programs_missing"

// FillSelectors puts a composition's name in the selectors. A name that cannot be a label value is an error.
func FillSelectors(selectors []string, name string) ([]string, error) {
	out := make([]string, 0, len(selectors))
	for _, s := range selectors {
		if strings.Contains(s, CompositionNamePlaceholder) {
			if errs := validation.IsValidLabelValue(name); len(errs) > 0 || name == "" {
				return nil, fmt.Errorf("the composition's name cannot be a label value: %s", strings.Join(errs, "; "))
			}
			s = strings.ReplaceAll(s, CompositionNamePlaceholder, name)
		}
		out = append(out, s)
	}
	return out, nil
}

// ParseSelectors reads the JSON list of label selectors. A selector that selects everything is refused: it would count every program
// of the namespace, the child's own copies included, as the platform's.
func ParseSelectors(s string) ([]string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var out []string
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		return nil, fmt.Errorf("platform program selectors: not a JSON list of strings: %w", err)
	}
	for _, sel := range out {
		p, err := labels.Parse(strings.ReplaceAll(sel, CompositionNamePlaceholder, "name"))
		if err != nil {
			return nil, fmt.Errorf("platform program selector %q: %w", sel, err)
		}
		if r, _ := p.Requirements(); len(r) == 0 {
			return nil, fmt.Errorf("platform program selector %q selects everything", sel)
		}
	}
	return out, nil
}

// PlatformPrograms implements ProgramLister.
func (p *KubeParent) PlatformPrograms(ctx context.Context, namespace string, sets [][]string, withUse bool) (Programs, error) {
	if len(sets) == 0 {
		return Programs{}, nil
	}
	own, err := p.selected(ctx, namespace, sets[0], withUse)
	if err != nil {
		return Programs{}, err
	}
	pods, claims := map[string]bool{}, map[string]bool{}
	for _, sel := range sets[1:] {
		other, err := p.selected(ctx, namespace, sel, false)
		if err != nil {
			return Programs{}, err
		}
		for i := range other.Pods {
			pods[other.Pods[i].Name] = true
		}
		for i := range other.PVCs {
			claims[other.PVCs[i].Name] = true
		}
	}
	out := Programs{Usage: own.Usage, HaveUsage: own.HaveUsage}
	for _, x := range own.Pods {
		if pods[x.Name] {
			out.Shared++
			continue
		}
		out.Pods = append(out.Pods, x)
	}
	for _, x := range own.PVCs {
		if claims[x.Name] {
			out.Shared++
			continue
		}
		out.PVCs = append(out.PVCs, x)
	}
	return out, nil
}

// selected is what one child's selectors match: the pods and claims of one namespace that any selector matches, and the claims those
// pods mount. A pod or claim that several selectors match is one.
func (p *KubeParent) selected(ctx context.Context, namespace string, selectors []string, withUse bool) (Programs, error) {
	pods := map[string]corev1.Pod{}
	claims := map[string]corev1.PersistentVolumeClaim{}
	out := Programs{Usage: map[string]PodUsage{}, HaveUsage: withUse}
	for _, sel := range selectors {
		opts := metav1.ListOptions{LabelSelector: sel, Limit: pageSize}
		for {
			l, err := p.CS.CoreV1().Pods(namespace).List(ctx, opts)
			if err != nil {
				return Programs{}, fmt.Errorf("list platform pods: %w", err)
			}
			for _, x := range l.Items {
				pods[x.Name] = x
			}
			if opts.Continue = l.Continue; opts.Continue == "" {
				break
			}
		}
		opts = metav1.ListOptions{LabelSelector: sel, Limit: pageSize}
		for {
			l, err := p.CS.CoreV1().PersistentVolumeClaims(namespace).List(ctx, opts)
			if err != nil {
				return Programs{}, fmt.Errorf("list platform claims: %w", err)
			}
			for _, x := range l.Items {
				claims[x.Name] = x
			}
			if opts.Continue = l.Continue; opts.Continue == "" {
				break
			}
		}
		if out.HaveUsage {
			m, err := p.Dyn.Resource(metricsGVR).Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: sel})
			if err != nil {
				out.HaveUsage = false // not served or refused: requests still count
				continue
			}
			for k, v := range usageOf(m.Items) {
				out.Usage[k] = v
			}
		}
	}
	for _, x := range pods {
		for _, v := range x.Spec.Volumes {
			if v.PersistentVolumeClaim == nil {
				continue
			}
			name := v.PersistentVolumeClaim.ClaimName
			if _, ok := claims[name]; ok {
				continue
			}
			c, err := p.CS.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				continue
			}
			if err != nil {
				return Programs{}, fmt.Errorf("get a platform claim: %w", err)
			}
			claims[name] = *c
		}
	}
	for _, x := range pods {
		out.Pods = append(out.Pods, x)
	}
	for _, x := range claims {
		out.PVCs = append(out.PVCs, x)
	}
	sort.Slice(out.Pods, func(i, j int) bool { return out.Pods[i].Name < out.Pods[j].Name })
	sort.Slice(out.PVCs, func(i, j int) bool { return out.PVCs[i].Name < out.PVCs[j].Name })
	return out, nil
}

// programSample turns the platform programs into the accumulator's inputs, all on the child's platform line. billed is on requests,
// used the same programs with their use figures.
func programSample(line Bucket, p Programs, ceiling Ceiling) (billed, used []PodObs, pvcs []PVCObs) {
	rs := &resolver{ceiling: ceiling, platformNS: map[string]bool{}, parentID: line.CompositionID, platformBP: line.Blueprint, parentVer: line.Version}
	for i := range p.Pods {
		rs.platformNS[p.Pods[i].Namespace] = true
	}
	for i := range p.PVCs {
		rs.platformNS[p.PVCs[i].Namespace] = true
	}
	billed, pvcs = classifySample(rs, p.Pods, p.PVCs, nil, false)
	used, _ = classifySample(rs, p.Pods, p.PVCs, p.Usage, p.HaveUsage)
	return billed, used, pvcs
}
