package childreader

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// MeterDefinition is the reader's view of a showback.krateo.io/v1alpha1 MeterDefinition
// (cluster-scoped, spec only). Paths are dotted field paths: no JSONPath, no CEL.
type MeterDefinition struct {
	Name       string
	Metric     string
	Unit       string
	Group      string // "" = core
	Kind       string
	Blueprints []string
	Where      []Where
	// HasClass is false when the definition carries no class stanza: the class is "".
	HasClass     bool
	ClassFrom    []ClassFrom
	ClassDefault string
	Quantity     Quantity
	Attributes   map[string]string // attribute name -> dotted path
}

// Where is an equality filter on a dotted path.
type Where struct{ Path, Equals string }

// ClassFrom is one fallback source of the class: the value at Path, mapped through Map when a Map
// is given (a value the Map does not name falls through to the next source).
type ClassFrom struct {
	Path string
	Map  map[string]string
}

// Quantity is a constant (Path == "") or the value at Path, scaled: q = value*Factor + Offset,
// then Mutate.
type Quantity struct {
	Value  float64
	Path   string
	Factor float64
	Offset float64
	Mutate string // none | ceil | floor | numbool
}

var metricRE = regexp.MustCompile(`^[a-z][a-z0-9_.-]*$`)

// ParseMeterDefinition reads one MeterDefinition object. An invalid definition is an error: it
// is skipped by the caller and counted, never half-applied.
func ParseMeterDefinition(u *unstructured.Unstructured) (MeterDefinition, error) {
	d := MeterDefinition{Name: u.GetName()}
	spec, ok, _ := unstructured.NestedMap(u.Object, "spec")
	if !ok {
		return d, errors.New("no spec")
	}
	d.Metric, _, _ = unstructured.NestedString(spec, "metric")
	d.Unit, _, _ = unstructured.NestedString(spec, "unit")
	if !metricRE.MatchString(d.Metric) {
		return d, fmt.Errorf("metric %q does not match %s", d.Metric, metricRE)
	}
	if d.Unit == "" {
		return d, errors.New("unit is required")
	}
	m, ok, _ := unstructured.NestedMap(spec, "match")
	if !ok {
		return d, errors.New("match is required")
	}
	res, _, _ := unstructured.NestedMap(m, "resource")
	d.Group, _, _ = unstructured.NestedString(res, "group")
	d.Kind, _, _ = unstructured.NestedString(res, "kind")
	if d.Kind == "" {
		return d, errors.New("match.resource.kind is required")
	}
	if bps, ok, _ := unstructured.NestedStringSlice(m, "blueprints"); ok {
		d.Blueprints = bps
	}
	if ws, ok, _ := unstructured.NestedSlice(m, "where"); ok {
		for _, w := range ws {
			wm, _ := w.(map[string]any)
			p, _ := wm["path"].(string)
			e, _ := wm["equals"].(string)
			if p == "" {
				return d, errors.New("match.where[].path is required")
			}
			d.Where = append(d.Where, Where{Path: p, Equals: e})
		}
	}
	if cl, ok, _ := unstructured.NestedMap(spec, "class"); ok {
		d.HasClass = true
		d.ClassDefault, _, _ = unstructured.NestedString(cl, "default")
		if d.ClassDefault == "" {
			return d, errors.New("class.default is required when class is present")
		}
		from, _, _ := unstructured.NestedSlice(cl, "from")
		for _, f := range from {
			fm, _ := f.(map[string]any)
			p, _ := fm["path"].(string)
			if p == "" {
				return d, errors.New("class.from[].path is required")
			}
			cf := ClassFrom{Path: p}
			if mm, ok := fm["map"].(map[string]any); ok {
				cf.Map = map[string]string{}
				for k, v := range mm {
					cf.Map[k], _ = v.(string)
				}
			}
			d.ClassFrom = append(d.ClassFrom, cf)
		}
	}
	q, ok, _ := unstructured.NestedMap(spec, "quantity")
	if !ok {
		return d, errors.New("quantity is required")
	}
	_, hasValue := q["value"]
	path, _ := q["path"].(string)
	switch {
	case hasValue && path != "":
		return d, errors.New("quantity takes value or path, not both")
	case hasValue:
		v, ok := toFloat(q["value"])
		if !ok {
			return d, errors.New("quantity.value is not a number")
		}
		d.Quantity = Quantity{Value: v}
	case path != "":
		d.Quantity = Quantity{Path: path, Factor: 1, Mutate: "none"}
		if f, ok := q["factor"]; ok {
			if d.Quantity.Factor, ok = toFloat(f); !ok {
				return d, errors.New("quantity.factor is not a number")
			}
		}
		if o, ok := q["offset"]; ok {
			if d.Quantity.Offset, ok = toFloat(o); !ok {
				return d, errors.New("quantity.offset is not a number")
			}
		}
		if mu, _ := q["mutate"].(string); mu != "" {
			switch mu {
			case "none", "ceil", "floor", "numbool":
				d.Quantity.Mutate = mu
			default:
				return d, fmt.Errorf("quantity.mutate %q is not none, ceil, floor or numbool", mu)
			}
		}
	default:
		return d, errors.New("quantity needs value or path")
	}
	if attrs, ok, _ := unstructured.NestedMap(spec, "attributes"); ok {
		d.Attributes = map[string]string{}
		for name, v := range attrs {
			vm, _ := v.(map[string]any)
			p, _ := vm["path"].(string)
			if p == "" {
				return d, fmt.Errorf("attributes.%s.path is required", name)
			}
			d.Attributes[name] = p
		}
	}
	return d, nil
}

// KindKey identifies the resource kind a definition matches.
func (d MeterDefinition) KindKey() string { return d.Group + "/" + d.Kind }

// Matches reports whether an object of d's kind is metered by d: the blueprint filter and the
// where filters. The kind itself is the caller's lookup key. blueprint is the blueprint of the
// composition the object belongs to ("" when it belongs to none).
func (d MeterDefinition) Matches(obj map[string]any, blueprint string) bool {
	if len(d.Blueprints) > 0 {
		found := false
		for _, b := range d.Blueprints {
			if b == blueprint && b != "" {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	for _, w := range d.Where {
		v, ok := lookup(obj, w.Path)
		if !ok || stringify(v) != w.Equals {
			return false
		}
	}
	return true
}

// Class returns the class of the object: the first source that yields a value (mapped through
// its Map when it has one), else the default; "" when the definition has no class stanza.
func (d MeterDefinition) Class(obj map[string]any) string {
	if !d.HasClass {
		return ""
	}
	for _, f := range d.ClassFrom {
		v, ok := lookup(obj, f.Path)
		if !ok {
			continue
		}
		s := stringify(v)
		if s == "" {
			continue
		}
		if f.Map != nil {
			if mv, ok := f.Map[s]; ok {
				return mv
			}
			continue
		}
		return s
	}
	return d.ClassDefault
}

// Extract returns the quantity of the object. An error means the value could not be read: the
// object is counted as observed but gets no ledger row.
func (d MeterDefinition) Extract(obj map[string]any) (float64, error) {
	if d.Quantity.Path == "" {
		return d.Quantity.Value, nil
	}
	v, ok := lookup(obj, d.Quantity.Path)
	if !ok {
		return 0, fmt.Errorf("no value at %s", d.Quantity.Path)
	}
	var f float64
	if b, isBool := v.(bool); isBool {
		if b {
			f = 1
		}
	} else if n, ok := toFloat(v); ok {
		f = n
	} else if s, ok := v.(string); ok {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "true":
			f = 1
		case "false":
			f = 0
		default:
			q, err := resource.ParseQuantity(strings.TrimSpace(s))
			if err != nil {
				return 0, fmt.Errorf("value at %s is not a number or a quantity", d.Quantity.Path)
			}
			f = q.AsApproximateFloat64()
		}
	} else {
		return 0, fmt.Errorf("value at %s is not a number", d.Quantity.Path)
	}
	f = f*d.Quantity.Factor + d.Quantity.Offset
	switch d.Quantity.Mutate {
	case "ceil":
		f = math.Ceil(f)
	case "floor":
		f = math.Floor(f)
	case "numbool":
		if f != 0 {
			f = 1
		}
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, fmt.Errorf("value at %s is not a non-negative finite number", d.Quantity.Path)
	}
	return f, nil
}

// Attrs returns the declared attributes of the object (a missing path carries no entry), plus the
// object's name, namespace and kind and, when there is one, its class.
func (d MeterDefinition) Attrs(u *unstructured.Unstructured, class string) map[string]string {
	out := map[string]string{"name": u.GetName(), "kind": u.GetKind()}
	if ns := u.GetNamespace(); ns != "" {
		out["namespace"] = ns
	}
	if class != "" {
		out["class"] = class
	}
	names := make([]string, 0, len(d.Attributes))
	for n := range d.Attributes {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if v, ok := lookup(u.Object, d.Attributes[n]); ok {
			if _, reserved := out[n]; !reserved {
				out[n] = stringify(v)
			}
		}
	}
	return out
}

// lookup follows a dotted field path through nested maps.
func lookup(obj map[string]any, path string) (any, bool) {
	var cur any = obj
	for _, seg := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[seg]; !ok || cur == nil {
			return nil, false
		}
	}
	return cur, true
}

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	}
	return 0, false
}

// stringify renders a scalar for comparison and for attributes. Whole numbers carry no fraction.
func stringify(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case int:
		return strconv.Itoa(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case map[string]any, []any:
		return "" // structures are never rendered into a row
	}
	return fmt.Sprint(v)
}
