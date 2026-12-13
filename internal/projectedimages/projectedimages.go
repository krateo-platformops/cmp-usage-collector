// Package projectedimages reads, from the PARENT cluster only, the images a tenant's
// compositions report running.
//
// A tenant child is just another composition of the parent: its platform status is projected onto
// the parent object that represents it (the SelfserviceKrateo of the tenant, in the tenant's host
// namespace), as a per-composition breakdown
//
//	status.<field>: [{compositionId, group, kind, namespace, images: [<imageID>, ...]}]
//
// and the collector reads that object like any other parent resource. It never opens the child:
// no child kubeconfig and no child credential are read, held or accepted anywhere in this
// program.
//
// The projection is written on behalf of the child and the tenant administers that child, so
// everything returned here is a CLAIM: the caller decides what, if anything, it proves.
package projectedimages

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	disc "github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

// Defaults of the contract with the platform that projects the breakdown.
const (
	DefaultGroup = "composition.krateo.io"
	DefaultKind  = "SelfserviceKrateo"
	DefaultField = "runningImagesByComposition"

	pageSize = 500
)

// ErrUnreadable is returned when the parent projection cannot be read.
var ErrUnreadable = errors.New("parent projection unreadable")

// Composition is one composition of a child as the parent projection reports it.
type Composition struct {
	Kind string
	// Group is the composition group; empty when the producer saw no group label.
	Group string
	// ID is the composition id (the krateo.io/composition-id the composition's pods carry).
	ID string
	// Kind is empty when the projecting pod lacked the labels: unattributable.
	// HasField is false when the projection carries no images for it at all: "no information",
	// never an empty set.
	HasField bool
	// ImageIDs are the raw kubelet imageID strings.
	ImageIDs []string
	// Stale is true when status.unrefreshedFields names the field: the value is a leftover.
	Stale bool
}

// Reader reads the projection from the parent. It is given only a parent client.
type Reader struct {
	// Parent must be an uncached reader.
	Parent client.Reader
	// Group and Kind of the parent object that carries the projection; Field is the status field.
	Group, Kind, Field string
	// Versions are the served versions to read (all are read and unioned). When empty, Served is
	// asked.
	Versions []string
	// Served returns the served versions of the group (discovery of the parent).
	Served func(ctx context.Context, group string) ([]string, error)
}

func orDefault(v, d string) string {
	if v != "" {
		return v
	}
	return d
}

// Compositions lists the compositions projected for one child: the objects of the projection Kind
// in the child's own HOST namespace, and nothing from any other namespace. One entry per
// composition id; the images of every version and object are unioned, and the entry is stale if
// any of them says so. Entries without an id are dropped. Every Kind is returned, an empty one
// included: the caller counts what it cannot attribute and never guesses a Kind.
func (r *Reader) Compositions(ctx context.Context, ch disc.Child, _ map[string]struct{}) ([]Composition, error) {
	group, kind, field := orDefault(r.Group, DefaultGroup), orDefault(r.Kind, DefaultKind), orDefault(r.Field, DefaultField)
	versions := r.Versions
	if len(versions) == 0 {
		if r.Served == nil {
			return nil, fmt.Errorf("%w: no version to read", ErrUnreadable)
		}
		v, err := r.Served(ctx, group)
		if err != nil {
			return nil, fmt.Errorf("%w: discovery of %s: %v", ErrUnreadable, group, err)
		}
		versions = v
	}
	versions = append([]string(nil), versions...)
	sort.Strings(versions)
	byID := map[string]*Composition{}
	var order []string
	for _, v := range versions {
		var cont string
		for {
			l := &unstructured.UnstructuredList{}
			l.SetGroupVersionKind(schema.GroupVersionKind{Group: group, Version: v, Kind: kind + "List"})
			if err := r.Parent.List(ctx, l, client.InNamespace(ch.HostNamespace), client.Limit(pageSize), client.Continue(cont)); err != nil {
				return nil, fmt.Errorf("%w: list %s %s in %s: %v", ErrUnreadable, kind, v, ch.HostNamespace, err)
			}
			for i := range l.Items {
				if l.Items[i].GetNamespace() != ch.HostNamespace {
					continue // never another tenant's object
				}
				for _, c := range parse(&l.Items[i], field) {
					if c.ID != "" {
						merge(byID, &order, c)
					}
				}
			}
			if cont = l.GetContinue(); cont == "" {
				break
			}
		}
	}
	out := make([]Composition, 0, len(order))
	for _, id := range order {
		out = append(out, *byID[id])
	}
	return out, nil
}

func merge(by map[string]*Composition, order *[]string, c Composition) {
	cur, ok := by[c.ID]
	if !ok {
		cp := c
		by[c.ID] = &cp
		*order = append(*order, c.ID)
		return
	}
	cur.HasField = cur.HasField || c.HasField
	cur.Stale = cur.Stale || c.Stale
	seen := map[string]struct{}{}
	for _, id := range cur.ImageIDs {
		seen[id] = struct{}{}
	}
	for _, id := range c.ImageIDs {
		if _, dup := seen[id]; !dup {
			cur.ImageIDs = append(cur.ImageIDs, id)
		}
	}
}

// parse reads status.<field>[] and status.unrefreshedFields of one parent object.
func parse(u *unstructured.Unstructured, field string) []Composition {
	raw, found, _ := unstructured.NestedSlice(u.Object, "status", field)
	if !found {
		return nil
	}
	un, _, _ := unstructured.NestedStringSlice(u.Object, "status", "unrefreshedFields")
	stale := Unrefreshed(un, field)
	var out []Composition
	for _, it := range raw {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		c := Composition{Stale: stale}
		c.ID, _ = m["compositionId"].(string)
		c.Kind, _ = m["kind"].(string)
		c.Group, _ = m["group"].(string)
		if imgs, ok := m["images"].([]any); ok {
			c.HasField = true
			for _, v := range imgs {
				if s, ok := v.(string); ok && s != "" {
					c.ImageIDs = append(c.ImageIDs, s)
				}
			}
		}
		out = append(out, c)
	}
	return out
}

// Unrefreshed reports whether status.unrefreshedFields names the field. The entries are accepted
// as the bare field name, a path ("status.<field>", "<field>[0]", "<field>.x") or with a leading
// dot or "status." prefix.
func Unrefreshed(entries []string, field string) bool {
	for _, e := range entries {
		e = strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(e), "."), "status.")
		e = strings.TrimPrefix(e, ".")
		if e == field || strings.HasPrefix(e, field+".") || strings.HasPrefix(e, field+"[") {
			return true
		}
	}
	return false
}
