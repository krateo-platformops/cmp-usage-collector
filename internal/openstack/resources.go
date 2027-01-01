package openstack

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/tags"
)

// The services a project's use is read from. A project's use of one service is a part: it is measured, held and sent as a whole.
const (
	ServiceCompute = "compute"
	ServiceVolume  = "volume"
	ServiceNetwork = "network"
)

// Services in the order they are read.
var Services = []string{ServiceCompute, ServiceVolume, ServiceNetwork}

// ServiceOf names the service a metric belongs to.
func ServiceOf(metric string) string {
	switch metric {
	case "storage.used":
		return ServiceVolume
	case "floating_ips.count":
		return ServiceNetwork
	}
	return ServiceCompute
}

// PartKey names a project's use of one service.
type PartKey struct{ ProjectID, Service string }

// ProjectInfo is what a project says about itself.
type ProjectInfo struct {
	Name string
	Tags map[string]string
}

// Resource is one server, volume, snapshot or floating IP. It carries no name: a resource is known by its id only.
type Resource struct {
	ID      string
	Created time.Time // zero when the service gave none
	Use     map[string]float64
	Tags    map[string]string // clean, see package tags
	Dropped tags.Dropped
	// Optional marks a resource the service may not count in the project's total (snapshots, cinder's no_snapshot_gb_quota).
	Optional bool
}

// Listing is a project's resources of one service. With Err set they could not be read; with Over there are more than the maximum.
type Listing struct {
	Resources []Resource
	Over      bool
	Err       error
}

// ResourceOptions makes Collect also list the single resources of every project.
type ResourceOptions struct {
	// MetadataKeys are the metadata keys known to be tags. Metadata can hold anything, credentials included: no other key is read out of it.
	MetadataKeys map[string]bool
	// KeysErr, when set, says that the list of those keys could not be read: which metadata is a tag is then unknown, so servers and
	// volumes count as unreadable.
	KeysErr error
	// Max is the most resources of one part that are listed.
	Max int
}

const (
	listPage = 500
	// novaTagsVersion is the first compute API version that shows a server's flavor (vCPU, RAM) and tags in the list.
	novaTagsVersion = "compute 2.47"
)

var idRe = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)

type link struct {
	Rel string `json:"rel"`
}

func hasNext(ls []link) bool {
	for _, l := range ls {
		if l.Rel == "next" {
			return true
		}
	}
	return false
}

// parseTime reads the time formats of the three services (Cinder leaves the zone out: UTC).
func parseTime(s string) time.Time {
	for _, f := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999"} {
		if t, err := time.Parse(f, s); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

// metadataTags takes the known tag keys out of a metadata map.
func (o *ResourceOptions) metadataTags(md map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range md {
		if o.MetadataKeys[k] {
			out[k] = v
		}
	}
	return out
}

func resourceTags(layers ...map[string]string) (map[string]string, tags.Dropped) {
	dropped := tags.Dropped{}
	clean := make([]map[string]string, 0, len(layers))
	for _, l := range layers {
		c, d := tags.Clean(l)
		dropped.Add(d)
		clean = append(clean, c)
	}
	out, d := tags.Merge(clean...)
	dropped.Add(d)
	return out, dropped
}

// pages reads a list page by page. The next page is asked for by the last id seen; the service's own next link is only a yes or no, its
// address is never followed. page returns the number of entries, the last id and whether there are more.
func pages(maxEntries int, page func(marker string) (n int, last string, next bool, err error)) error {
	marker, seen := "", 0
	for {
		n, last, next, err := page(marker)
		if err != nil {
			return err
		}
		seen += n
		if !next || n == 0 || seen > maxEntries {
			return nil
		}
		if last == "" || last == marker {
			return errors.New("the list does not advance")
		}
		marker = last
	}
}

func pageURL(base, marker string) string {
	u := fmt.Sprintf("%s?limit=%d", base, listPage)
	if marker != "" {
		u += "&marker=" + url.QueryEscape(marker)
	}
	return u
}

// finish applies the maximum, and refuses a list with an entry that has no usable id or appears twice: such a list says nothing certain.
func finish(rs []Resource, projectID string, maxEntries int, err error) Listing {
	if err != nil {
		return Listing{Err: err}
	}
	if len(rs) > maxEntries {
		return Listing{Over: true}
	}
	seen := map[string]bool{projectID: true}
	for _, r := range rs {
		if !idRe.MatchString(r.ID) || seen[r.ID] {
			return Listing{Err: errors.New("an entry has no usable id, or an id appears twice")}
		}
		seen[r.ID] = true
	}
	return Listing{Resources: rs}
}

func (c *Client) listServers(ctx context.Context, nova, tok, projectID string) Listing {
	if c.Resources.KeysErr != nil {
		return Listing{Err: c.Resources.KeysErr}
	}
	var out []Resource
	err := pages(c.Resources.Max, func(marker string) (int, string, bool, error) {
		var body struct {
			Servers []struct {
				ID       string             `json:"id"`
				Created  string             `json:"created"`
				Metadata *map[string]string `json:"metadata"`
				Tags     *[]string          `json:"tags"`
				Flavor   struct {
					VCPUs *float64 `json:"vcpus"`
					RAM   *float64 `json:"ram"`
				} `json:"flavor"`
			} `json:"servers"`
			Links []link `json:"servers_links"`
		}
		if err := c.getVersioned(ctx, pageURL(nova+"/servers/detail", marker), tok, novaTagsVersion, &body); err != nil {
			return 0, "", false, err
		}
		last := ""
		for _, s := range body.Servers {
			last = s.ID
			if s.Metadata == nil || s.Tags == nil || s.Flavor.VCPUs == nil || s.Flavor.RAM == nil || *s.Flavor.VCPUs < 0 || *s.Flavor.RAM < 0 {
				return 0, "", false, errors.New("a server without metadata, tags, vcpus or ram (compute API below 2.47?)")
			}
			split, dup := tags.Split(*s.Tags)
			t, d := resourceTags(c.Resources.metadataTags(*s.Metadata), split)
			d.Add(dup)
			out = append(out, Resource{ID: s.ID, Created: parseTime(s.Created), Tags: t, Dropped: d,
				Use: map[string]float64{"instances.count": 1, "vcpu.used": *s.Flavor.VCPUs, "ram.used": *s.Flavor.RAM}})
		}
		return len(body.Servers), last, hasNext(body.Links), nil
	})
	return finish(out, projectID, c.Resources.Max, err)
}

type sized struct {
	ID       string             `json:"id"`
	Created  string             `json:"created_at"`
	Size     *float64           `json:"size"`
	Metadata *map[string]string `json:"metadata"`
}

func (c *Client) listVolumes(ctx context.Context, cinder, tok, projectID string) Listing {
	if c.Resources.KeysErr != nil {
		return Listing{Err: c.Resources.KeysErr}
	}
	var out []Resource
	for _, kind := range []string{"volumes", "snapshots"} {
		err := pages(c.Resources.Max, func(marker string) (int, string, bool, error) {
			var body struct {
				Volumes       *[]sized `json:"volumes"`
				Snapshots     *[]sized `json:"snapshots"`
				VolumeLinks   []link   `json:"volumes_links"`
				SnapshotLinks []link   `json:"snapshots_links"`
			}
			if err := c.getJSON(ctx, pageURL(cinder+"/"+kind+"/detail", marker), tok, &body); err != nil {
				return 0, "", false, err
			}
			list, links := body.Volumes, body.VolumeLinks
			if kind == "snapshots" {
				list, links = body.Snapshots, body.SnapshotLinks
			}
			if list == nil {
				return 0, "", false, fmt.Errorf("the answer has no %s", kind)
			}
			last := ""
			for _, v := range *list {
				last = v.ID
				if v.Metadata == nil || v.Size == nil || *v.Size < 0 {
					return 0, "", false, fmt.Errorf("an entry of %s without metadata or size", kind)
				}
				t, d := resourceTags(c.Resources.metadataTags(*v.Metadata))
				out = append(out, Resource{ID: v.ID, Created: parseTime(v.Created), Tags: t, Dropped: d, Optional: kind == "snapshots",
					Use: map[string]float64{"storage.used": *v.Size}})
			}
			return len(*list), last, hasNext(links), nil
		})
		if err != nil {
			return Listing{Err: err}
		}
	}
	return finish(out, projectID, c.Resources.Max, nil)
}

type floatingIP struct {
	ID        string   `json:"id"`
	ProjectID string   `json:"project_id"`
	TenantID  string   `json:"tenant_id"`
	Created   string   `json:"created_at"`
	Tags      []string `json:"tags"` // absent when the network service has no tags at all: then there are none
}

func (c *Client) listFloatingIPs(fips []floatingIP, projectID string) Listing {
	out := make([]Resource, 0, len(fips))
	for _, f := range fips {
		split, dup := tags.Split(f.Tags)
		t, d := resourceTags(split)
		d.Add(dup)
		out = append(out, Resource{ID: f.ID, Created: parseTime(f.Created), Tags: t, Dropped: d, Use: map[string]float64{"floating_ips.count": 1}})
	}
	return finish(out, projectID, c.Resources.Max, nil)
}

// getVersioned is getJSON asking for one version of the service's API.
func (c *Client) getVersioned(ctx context.Context, u, token, version string, v any) error {
	return c.doWith(ctx, http.MethodGet, u, token, map[string]string{"OpenStack-API-Version": version}, nil, v)
}
