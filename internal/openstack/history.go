package openstack

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/tags"
)

// What a project reader can still learn about the past (docs/design.md, "Windows filled afterwards").
//
// Compute keeps deleted servers and shows them to their project when it is asked for what changed since a time. Block storage and network
// show only what exists: a volume or floating IP deleted meanwhile leaves no trace, so about them only a minimum can be known.

// PastResource is one resource and the time for which its use is known.
type PastResource struct {
	Resource
	Ended time.Time // when it was deleted; zero while it exists
	// Since is from when on Use is known to hold: before the last change it may have been another.
	Since time.Time
	// Unsure: it was resized, or it is not known when it ended. Its use at a time in the past is not known.
	Unsure bool
}

// At says whether the resource certainly existed at t with this use.
func (p *PastResource) At(t time.Time) bool {
	return !p.Unsure && !p.Created.IsZero() && !p.Created.After(t) && !p.Since.After(t) && (p.Ended.IsZero() || p.Ended.After(t))
}

// Past is a part's resources. With Err set they could not be read.
type Past struct {
	Resources []PastResource
	Err       error
}

const (
	// pastSlack widens the question: the clocks of two systems differ.
	pastSlack = 5 * time.Minute
	// maxActionLists is the most servers of one part whose actions are read. Above it the changed ones count as unsure.
	maxActionLists = 200
	// maxPast is the most entries of one list that are read.
	maxPast = 20000
)

// History reads what is still known of the given parts since a time each.
func (c *Client) History(ctx context.Context, cr Credentials, since map[PartKey]time.Time) (map[PartKey]Past, error) {
	authURL, err := c.Map(strings.TrimRight(cr.AuthURL, "/"))
	if err != nil {
		return nil, fmt.Errorf("%w: auth URL %q: %v", ErrAuth, cr.AuthURL, err)
	}
	out := map[PartKey]Past{}
	byProject := map[string][]PartKey{}
	for k := range since {
		byProject[k.ProjectID] = append(byProject[k.ProjectID], k)
	}
	ids := make([]string, 0, len(byProject))
	for id := range byProject {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		tok, cat, err := c.token(ctx, authURL, cr, &scope{ProjectID: id})
		if err != nil {
			for _, k := range byProject[id] {
				out[k] = Past{Err: err}
			}
			continue
		}
		nova, cinder, neutron := c.endpoints(cat, cr.Region, &Result{}, map[string]bool{})
		for _, k := range byProject[id] {
			base, read := nova, c.pastServers
			switch k.Service {
			case ServiceVolume:
				base, read = cinder, c.pastVolumes
			case ServiceNetwork:
				base, read = neutron, c.pastFloatingIPs
			}
			if base == "" {
				out[k] = Past{Err: errors.New("the service has no usable address")}
				continue
			}
			rs, err := read(ctx, base, tok, id, since[k].Add(-pastSlack))
			out[k] = Past{Resources: rs, Err: err}
		}
	}
	return out, nil
}

func (c *Client) keys() *ResourceOptions {
	if c.Resources != nil && c.Resources.KeysErr == nil {
		return c.Resources
	}
	return &ResourceOptions{}
}

func (c *Client) pastServers(ctx context.Context, nova, tok, _ string, since time.Time) ([]PastResource, error) {
	type server struct {
		ID         string            `json:"id"`
		Status     string            `json:"status"`
		Created    string            `json:"created"`
		Updated    string            `json:"updated"`
		Terminated string            `json:"OS-SRV-USG:terminated_at"`
		Metadata   map[string]string `json:"metadata"`
		Tags       []string          `json:"tags"`
		Flavor     struct {
			VCPUs *float64 `json:"vcpus"`
			RAM   *float64 `json:"ram"`
		} `json:"flavor"`
	}
	found := map[string]server{}
	// Those that exist, then those that changed since, deleted ones included: the second answer is the later one.
	for _, query := range []string{"", "&changes-since=" + url.QueryEscape(since.UTC().Format("2006-01-02T15:04:05Z"))} {
		err := pages(maxPast, func(marker string) (int, string, bool, error) {
			var body struct {
				Servers *[]server `json:"servers"`
				Links   []link    `json:"servers_links"`
			}
			if err := c.getVersioned(ctx, pageURL(nova+"/servers/detail", marker)+query, tok, novaTagsVersion, &body); err != nil {
				return 0, "", false, err
			}
			if body.Servers == nil {
				return 0, "", false, errors.New("the answer has no servers")
			}
			last := ""
			for _, s := range *body.Servers {
				last = s.ID
				if !idRe.MatchString(s.ID) || s.Flavor.VCPUs == nil || s.Flavor.RAM == nil || *s.Flavor.VCPUs < 0 || *s.Flavor.RAM < 0 || parseTime(s.Created).IsZero() {
					return 0, "", false, errors.New("a server without a usable id, creation time, vcpus or ram (compute API below 2.47?)")
				}
				found[s.ID] = s
			}
			return len(*body.Servers), last, hasNext(body.Links), nil
		})
		if err != nil {
			return nil, err
		}
		if len(found) > maxPast {
			return nil, fmt.Errorf("more than %d servers", maxPast)
		}
	}
	ids := make([]string, 0, len(found))
	for id := range found {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]PastResource, 0, len(ids))
	asked := 0
	for _, id := range ids {
		s := found[id]
		split, dup := tags.Split(s.Tags)
		t, d := resourceTags(c.keys().metadataTags(s.Metadata), split)
		d.Add(dup)
		p := PastResource{Resource: Resource{ID: id, Created: parseTime(s.Created), Tags: t, Dropped: d,
			Use: map[string]float64{"instances.count": 1, "vcpu.used": *s.Flavor.VCPUs, "ram.used": *s.Flavor.RAM}}, Ended: parseTime(s.Terminated)}
		deleted := strings.EqualFold(s.Status, "DELETED")
		if strings.EqualFold(s.Status, "SOFT_DELETED") {
			p.Unsure = true // no longer in the project's total, and when that began is not shown
		}
		if u := parseTime(s.Updated); !p.Unsure && (deleted || u.IsZero() || !u.Before(since)) {
			if asked++; asked > maxActionLists {
				p.Unsure = true
			} else {
				ended, resized, err := c.actions(ctx, nova, tok, id, since)
				if err != nil {
					return nil, err
				}
				if deleted && p.Ended.IsZero() { // a server that never ran has no such time
					p.Ended = ended
				}
				p.Unsure = resized || (deleted && p.Ended.IsZero())
			}
		}
		if !deleted {
			p.Ended = time.Time{}
		}
		out = append(out, p)
	}
	return out, nil
}

// actions reads what was done to a server: when its deletion began, and whether it was resized since.
func (c *Client) actions(ctx context.Context, nova, tok, id string, since time.Time) (ended time.Time, resized bool, err error) {
	var body struct {
		Actions *[]struct {
			Action string `json:"action"`
			Start  string `json:"start_time"`
		} `json:"instanceActions"`
	}
	if err := c.getVersioned(ctx, nova+"/servers/"+url.PathEscape(id)+"/os-instance-actions", tok, novaTagsVersion, &body); err != nil {
		return ended, false, err
	}
	if body.Actions == nil {
		return ended, false, errors.New("the answer has no instanceActions")
	}
	for _, a := range *body.Actions {
		at := parseTime(a.Start)
		switch name := strings.ToLower(a.Action); {
		case strings.Contains(name, "resize"): // resize, confirmResize, revertResize
			resized = resized || at.IsZero() || !at.Before(since)
		case (name == "delete" || name == "forcedelete") && at.After(ended):
			ended = at
		}
	}
	return ended, resized, nil
}

func (c *Client) pastVolumes(ctx context.Context, cinder, tok, _ string, _ time.Time) ([]PastResource, error) {
	var out []PastResource
	for _, kind := range []string{"volumes", "snapshots"} {
		err := pages(maxPast, func(marker string) (int, string, bool, error) {
			type entry struct {
				sized
				Updated string `json:"updated_at"`
			}
			var body struct {
				Volumes       *[]entry `json:"volumes"`
				Snapshots     *[]entry `json:"snapshots"`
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
				if !idRe.MatchString(v.ID) || v.Size == nil || *v.Size < 0 || parseTime(v.Created).IsZero() {
					return 0, "", false, fmt.Errorf("an entry of %s without a usable id, size or creation time", kind)
				}
				var md map[string]string
				if v.Metadata != nil {
					md = *v.Metadata
				}
				t, d := resourceTags(c.keys().metadataTags(md))
				// Before its last change a volume may have been smaller, or another project's.
				out = append(out, PastResource{Since: parseTime(v.Updated), Unsure: v.Updated != "" && parseTime(v.Updated).IsZero(),
					Resource: Resource{ID: v.ID, Created: parseTime(v.Created), Tags: t, Dropped: d, Optional: kind == "snapshots", Use: map[string]float64{"storage.used": *v.Size}}})
			}
			return len(*list), last, hasNext(links), nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, unique(out)
}

func (c *Client) pastFloatingIPs(ctx context.Context, neutron, tok, projectID string, _ time.Time) ([]PastResource, error) {
	var body struct {
		FloatingIPs *[]floatingIP `json:"floatingips"`
	}
	if err := c.getJSON(ctx, neutron+"/v2.0/floatingips?project_id="+url.QueryEscape(projectID), tok, &body); err != nil {
		return nil, err
	}
	if body.FloatingIPs == nil {
		return nil, errors.New("the answer has no floatingips")
	}
	var out []PastResource
	for _, f := range *body.FloatingIPs {
		if f.ProjectID != projectID && (f.ProjectID != "" || f.TenantID != projectID) {
			continue
		}
		if !idRe.MatchString(f.ID) || parseTime(f.Created).IsZero() {
			return nil, errors.New("a floating IP without a usable id or creation time")
		}
		split, dup := tags.Split(f.Tags)
		t, d := resourceTags(split)
		d.Add(dup)
		out = append(out, PastResource{Resource: Resource{ID: f.ID, Created: parseTime(f.Created), Tags: t, Dropped: d, Use: map[string]float64{"floating_ips.count": 1}}})
	}
	return out, unique(out)
}

func unique(rs []PastResource) error {
	seen := map[string]bool{}
	for _, r := range rs {
		if seen[r.ID] {
			return errors.New("an id appears twice in the list")
		}
		seen[r.ID] = true
	}
	return nil
}
