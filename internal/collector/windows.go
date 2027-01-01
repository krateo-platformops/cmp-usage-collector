package collector

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
	"github.com/krateo-platformops/cmp-usage-collector/internal/tags"
)

// How the measured windows become records (docs/design.md, "Tags, instance and single resources").
//
// A project's use of one service is a PART: it is sent, held or lost as a whole. With ResourceRecords off a part is one row per metric on
// the project, as it always was. With it on, every server, volume, snapshot and floating IP gets a row with its own tags, and the
// project's row carries what is left of the project's total, so the rows of a part always add up to the total that was measured.

// ResourceRecordsConfig turns on one record per resource.
type ResourceRecordsConfig struct {
	Enabled bool
	// MaxPerTenant is the most resources of one tenant that get rows of their own. A part that does not fit stays on the project's row.
	MaxPerTenant int
	// MetadataKeys are the metadata keys that are tags; Published names a ConfigMap that lists more of them (nil: none).
	MetadataKeys []string
	Published    *PublishedKeys
}

// PublishedKeys is a ConfigMap whose Key holds tag keys, split at commas, blanks and line breaks.
type PublishedKeys struct{ Namespace, Name, Key string }

const (
	// holdFor is how long a window waits for its tags or its instance. Only records per resource ever wait.
	holdFor = 24 * time.Hour
	// maxDecoded bounds what is unpacked from the stored windows. maxStored (below) bounds what is stored: a Secret holds 1 MiB.
	maxDecoded = 32 << 20
	// storedSpare is kept free for what is noted next to the held parts.
	storedSpare = 1 << 10
	// flushPerAttempt bounds the late records sent in one attempt, flushBatch those of one request.
	flushPerAttempt = 20000
	flushBatch      = 5000
)

var maxStored = 700 << 10

type heldPart struct {
	Window     int64     `json:"w"`
	Project    string    `json:"p"`
	Service    string    `json:"s"`
	Quantities []float64 `json:"q"` // in the order of metricsOf(Service)
}

func (h heldPart) key() openstack.PartKey {
	return openstack.PartKey{ProjectID: h.Project, Service: h.Service}
}

// doneWindow says that a window's rows per resource were sent. Another reading of the same window (a restart, or the setting switched
// off) would find other resources and count both, so only the parts still pending are read again.
type doneWindow struct {
	Window    int64    `json:"w"`
	Pending   []string `json:"pending,omitempty"`
	Resources int      `json:"resources,omitempty"`
}

// windowState is what is stored per installation: ids and quantities, no credential, no name, no tag.
type windowState struct {
	Done     *doneWindow       `json:"done,omitempty"`
	Held     []heldPart        `json:"held,omitempty"`
	Reported map[string]string `json:"reported,omitempty"`
	Whole    *WholeParts       `json:"whole,omitempty"`
}

// WholeParts are the held parts that were sent whole because the tags of their resources could not be read in time.
type WholeParts struct {
	Parts       int       `json:"parts"`
	FirstWindow time.Time `json:"firstWindow"` // the earliest and the latest window among them
	LastWindow  time.Time `json:"lastWindow"`
}

func (w *WholeParts) add(window time.Time) *WholeParts {
	if w == nil {
		return &WholeParts{Parts: 1, FirstWindow: window, LastWindow: window}
	}
	n := *w
	n.Parts++
	if window.Before(n.FirstWindow) {
		n.FirstWindow = window
	}
	if window.After(n.LastWindow) {
		n.LastWindow = window
	}
	return &n
}

func (w *windowState) empty() bool {
	return w.Done == nil && len(w.Held) == 0 && len(w.Reported) == 0 && w.Whole == nil
}

// encodeState packs the state; fits is false when it is more than may be stored, or than would be unpacked again.
func encodeState(w *windowState) (data []byte, fits bool, err error) {
	raw, err := json.Marshal(w)
	if err != nil {
		return nil, false, err
	}
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	if _, err := z.Write(raw); err != nil {
		return nil, false, err
	}
	if err := z.Close(); err != nil {
		return nil, false, err
	}
	return b.Bytes(), b.Len() <= maxStored && len(raw) <= maxDecoded, nil
}

func decodeState(data []byte) (*windowState, error) {
	w := &windowState{}
	if len(data) == 0 {
		return w, nil
	}
	z, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	if err := json.NewDecoder(io.LimitReader(z, maxDecoded)).Decode(w); err != nil {
		return nil, err
	}
	for _, h := range w.Held {
		if len(h.Quantities) != len(metricsOf(h.Service)) {
			return nil, errors.New("a held part does not have its service's quantities")
		}
	}
	return w, nil
}

type metric struct{ name, unit string }

func metricsOf(service string) []metric {
	switch service {
	case openstack.ServiceCompute:
		return []metric{{"instances.count", "count"}, {"vcpu.used", "cores"}, {"ram.used", "MiB"}}
	case openstack.ServiceVolume:
		return []metric{{"storage.used", "GiB"}}
	case openstack.ServiceNetwork:
		return []metric{{"floating_ips.count", "count"}}
	}
	return nil
}

func partName(k openstack.PartKey) string { return k.ProjectID + "/" + k.Service }

// loadState reads the installation's stored windows. What could not be written last time is still in memory and goes first.
func (c *Collector) loadState(ctx context.Context, k store.Key, st *InstallState, log logr.Logger) error {
	if st.loop.dirty {
		return nil
	}
	data, rev, err := c.Windows.LoadWindows(ctx, k)
	if err != nil {
		return err
	}
	w, err := decodeState(data)
	if err != nil {
		// Unreadable content can never become readable again. What it held is lost, and that is said.
		log.Error(err, "the stored windows do not decode; starting with none")
		st.loop.lost++
		w = &windowState{}
	}
	st.loop.win, st.loop.rev, st.loop.stored, st.loop.read = w, rev, data, true
	return nil
}

// overflow is how many of the oldest held parts there is no room to store. They are sent whole now: a total that is known is not dropped.
func overflow(w *windowState) (int, error) {
	try := *w
	for {
		data, fits, err := encodeState(&try)
		if err != nil || (fits && len(data) <= maxStored-storedSpare) || len(try.Held) == 0 {
			return len(w.Held) - len(try.Held), err
		}
		try.Held = try.Held[len(try.Held)/10+1:]
	}
}

// saveState writes the stored windows when they changed. A failure keeps them in memory for the next attempt; when another process wrote
// them meanwhile, that process measured the same windows and its content stands.
func (c *Collector) saveState(ctx context.Context, k store.Key, st *InstallState, log logr.Logger) {
	if st.loop.win.empty() && st.loop.rev == "" {
		st.loop.dirty = false
		return
	}
	data, fits, err := encodeState(st.loop.win)
	for err == nil && !fits && len(st.loop.win.Held) > 0 {
		n := len(st.loop.win.Held)/10 + 1 // the oldest first
		st.loop.win.Held = st.loop.win.Held[n:]
		st.loop.lost += n
		data, fits, err = encodeState(st.loop.win)
	}
	if err != nil {
		log.Error(err, "the windows to store do not encode")
		return
	}
	if !st.loop.dirty && bytes.Equal(data, st.loop.stored) {
		return
	}
	rev, err := c.Windows.SaveWindows(ctx, k, data, st.loop.rev)
	switch {
	case err == nil:
		st.loop.rev, st.loop.stored, st.loop.dirty = rev, data, false
	case errors.Is(err, store.ErrConflict):
		st.loop.dirty = false
		log.Error(err, "the windows were stored by another process; its content is used")
	default:
		st.loop.dirty = true
		log.Error(err, "the windows could not be stored; kept in memory until the next attempt")
	}
	if err != nil {
		c.Metrics.WindowStoreErrors.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster).Inc()
	}
}

type part struct {
	key openstack.PartKey
	q   []float64
}

// partsOf groups the project samples of a collection, in the order they were read.
func partsOf(samples []openstack.Sample) []part {
	var out []part
	at := map[openstack.PartKey]int{}
	for _, s := range samples {
		if s.Capacity {
			continue
		}
		k := openstack.PartKey{ProjectID: s.ResourceID, Service: openstack.ServiceOf(s.Metric)}
		ms := metricsOf(k.Service)
		i, ok := at[k]
		if !ok {
			i = len(out)
			at[k] = i
			out = append(out, part{key: k, q: make([]float64, len(ms))})
		}
		for j, m := range ms {
			if m.name == s.Metric {
				out[i].q[j] = s.Quantity
			}
		}
	}
	return out
}

// sender builds the records of one installation.
type sender struct {
	c       *Collector
	ch      discovery.Child
	uid     string
	names   map[string]string            // project id -> name
	project map[string]map[string]string // project id -> its clean tags
}

func (s *sender) record(resource, metricName, unit string, q float64, ws time.Time, tags map[string]string) showback.UsageRecord {
	cfg := s.c.Cfg
	return showback.UsageRecord{
		// The id is the one without the instance, on purpose: a record sent before the instance was known, or by an earlier release, is
		// replaced by this one and not counted next to it.
		RecordID: showback.RecordID(cfg.Source, cfg.Org, s.ch.Tenant, cfg.Blueprint, resource, metricName, ws),
		Org:      cfg.Org, Tenant: s.ch.Tenant, Blueprint: cfg.Blueprint, ResourceID: resource, Metric: metricName, Quantity: q, Unit: unit,
		WindowStart: ws, WindowEnd: ws.Add(cfg.Interval), Tags: tags, Source: cfg.Source, CompositionID: s.uid,
	}
}

func (s *sender) own(project string, clean map[string]string) map[string]string {
	out := make(map[string]string, len(clean)+2)
	for k, v := range clean {
		out[k] = v
	}
	out[TagChild] = s.ch.VCluster
	if name, ok := s.names[project]; ok { // unknown only for a held total whose project is gone
		out[TagProject] = name
	}
	return out
}

// split gives every resource its rows and leaves the rest on the project's. ok is false when the resources add up to more than the total.
func (s *sender) split(p part, ws time.Time, resources []openstack.Resource) (recs []showback.UsageRecord, ok bool) {
	ms := metricsOf(p.key.Service)
	sum := func(optional bool) []float64 {
		out := make([]float64, len(ms))
		for _, r := range resources {
			if r.Optional && !optional {
				continue
			}
			for j, m := range ms {
				out[j] += r.Use[m.name]
			}
		}
		return out
	}
	fits := func(got []float64) bool {
		for j := range got {
			if got[j] > p.q[j] {
				return false
			}
		}
		return true
	}
	got, optional := sum(true), true
	ok = fits(got)
	if !ok {
		if without := sum(false); fits(without) {
			// Snapshots that do not fit are not part of the project's total: the service does not count them.
			got, optional, ok = without, false, true
		}
	}
	for j, m := range ms {
		// Always sent, zero included: it replaces a row with the whole total that was sent for this window before.
		recs = append(recs, s.record(p.key.ProjectID, m.name, m.unit, max(0, p.q[j]-got[j]), ws, s.own(p.key.ProjectID, s.project[p.key.ProjectID])))
	}
	for _, r := range resources {
		if r.Optional && !optional {
			continue
		}
		merged, _ := tags.Merge(r.Tags, s.project[p.key.ProjectID])
		for _, m := range ms {
			recs = append(recs, s.record(r.ID, m.name, m.unit, r.Use[m.name], ws, s.own(p.key.ProjectID, merged)))
		}
	}
	return recs, ok
}

func (s *sender) whole(p part, ws time.Time) []showback.UsageRecord {
	var recs []showback.UsageRecord
	for j, m := range metricsOf(p.key.Service) {
		recs = append(recs, s.record(p.key.ProjectID, m.name, m.unit, p.q[j], ws, s.own(p.key.ProjectID, s.project[p.key.ProjectID])))
	}
	return recs
}

// late is a held part that waited too long: the project's total under the project's own record ids, marked as not split.
func (s *sender) late(p part, ws time.Time) []showback.UsageRecord {
	recs := s.whole(p, ws)
	for i := range recs {
		recs[i].Tags[TagResourceTags] = ResourceTagsNotRead
	}
	return recs
}

// findings is what one attempt has to report.
type findings struct {
	dropped    tags.Dropped
	unreadable map[string]bool // services whose tags could not be read
	over       int             // parts that stay on the project's row because of the maximum
	resources  int             // resources with rows of their own
}

// deliver sends one collection: the current window's parts, then what was held. It returns the number of records of the current window.
func (c *Collector) deliver(ctx context.Context, ch discovery.Child, in discovery.Install, ws time.Time, st *InstallState, res openstack.Result, inst instance, log logr.Logger) (int, findings, error) {
	on := c.Cfg.ResourceRecords.Enabled
	f := findings{dropped: tags.Dropped{}, unreadable: map[string]bool{}}
	s := &sender{c: c, ch: ch, uid: inst.uid, names: map[string]string{}, project: map[string]map[string]string{}}
	for id, info := range res.Info {
		clean, d := tags.Unreserved(info.Tags, TagChild, TagProject, TagResourceTags)
		if on {
			var more tags.Dropped
			clean, d = tags.Clean(info.Tags)
			clean, more = tags.Merge(clean)
			d.Add(more)
		}
		f.dropped.Add(d)
		s.names[id], s.project[id] = info.Name, clean
	}

	pending := map[string]bool{}
	again := st.loop.win.Done != nil && st.loop.win.Done.Window == ws.Unix()
	if again {
		for _, p := range st.loop.win.Done.Pending {
			pending[p] = true
		}
	}

	var records []showback.UsageRecord
	for _, smp := range res.Samples {
		if smp.Capacity && c.Cfg.Capacity != CapacityOff {
			records = append(records, s.record(ch.VCluster+"/"+in.Namespace+"/"+smp.ResourceID, smp.Metric, smp.Unit, smp.Quantity, ws, map[string]string{TagChild: ch.VCluster}))
		}
	}
	var hold []heldPart
	exceeded := func(service string) {
		c.Metrics.ListExceedsTotal.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, service).Inc()
	}
	sent := map[openstack.PartKey]bool{}
	whole := map[openstack.PartKey]bool{} // parts that stay on the project's row because of the maximum
	room := c.Cfg.ResourceRecords.MaxPerTenant - c.resourcesOfOthers(ch.Tenant, ch.Key(in))
	for _, p := range partsOf(res.Samples) {
		l := res.Listings[p.key]
		if on && l.Err == nil {
			if l.Over || len(l.Resources) > room {
				whole[p.key] = true
				f.over++
			} else {
				room -= len(l.Resources)
				f.resources += len(l.Resources)
				for _, r := range l.Resources {
					f.dropped.Add(r.Dropped)
					_, more := tags.Merge(r.Tags, s.project[p.key.ProjectID])
					f.dropped.Add(more)
				}
			}
		}
		if on && l.Err != nil {
			f.unreadable[p.key.Service] = true
			log.Info("the single resources could not be read; the part is held", "project", p.key.ProjectID, "service", p.key.Service, "error", l.Err.Error())
		}
		if again && !pending[partName(p.key)] {
			continue
		}
		switch {
		case inst.wait || (on && l.Err != nil):
			hold = append(hold, heldPart{Window: ws.Unix(), Project: p.key.ProjectID, Service: p.key.Service, Quantities: p.q})
			continue
		case on && !whole[p.key]:
			recs, ok := s.split(p, ws, l.Resources)
			if !ok {
				exceeded(p.key.Service)
			}
			records = append(records, recs...)
		default:
			records = append(records, s.whole(p, ws)...)
		}
		sent[p.key] = true
	}
	if err := c.Sink.Post(ctx, records); err != nil {
		return 0, f, err
	}

	// Sent: from here on the window's parts are done, except those that could not be measured.
	if on || again {
		d := &doneWindow{Window: ws.Unix(), Resources: f.resources}
		for _, k := range res.Missing {
			if !again || pending[partName(k)] {
				d.Pending = append(d.Pending, partName(k))
			}
		}
		sort.Strings(d.Pending)
		st.loop.win.Done = d
	} else {
		st.loop.win.Done = nil
	}
	c.setResources(ch.Tenant, ch.Key(in), f.resources)
	var held []heldPart
	for _, h := range st.loop.win.Held {
		if h.Window != ws.Unix() || !sent[h.key()] { // what an earlier attempt of this window held and this one sent is done
			held = append(held, h)
		}
	}
	st.loop.win.Held = addHeld(held, hold)
	c.flush(ctx, ws, st, s, res, inst, whole, exceeded, log)
	return len(records), f, nil
}

func addHeld(held, more []heldPart) []heldPart {
	type id struct {
		w int64
		k openstack.PartKey
	}
	at := map[id]int{}
	for i, h := range held {
		at[id{h.Window, h.key()}] = i
	}
	for _, h := range more {
		if i, ok := at[id{h.Window, h.key()}]; ok {
			held[i] = h
			continue
		}
		held = append(held, h)
	}
	sort.SliceStable(held, func(i, j int) bool { return held[i].Window < held[j].Window })
	return held
}

// flush sends what was held in earlier windows and can be sent now, oldest first. What waited longer than holdFor, or has no room to wait,
// is sent as it can be: split if its tags are readable, otherwise whole and marked. Either way it is no longer held, so it is final.
func (c *Collector) flush(ctx context.Context, ws time.Time, st *InstallState, s *sender, res openstack.Result, inst instance,
	whole map[openstack.PartKey]bool, exceeded func(string), log logr.Logger) {
	on := c.Cfg.ResourceRecords.Enabled
	var keep []heldPart
	var batch []showback.UsageRecord
	var inBatch []heldPart
	var lateIn []time.Time // the windows of the marked parts in the batch
	marked := map[time.Time]int{}
	full, err := overflow(st.loop.win)
	if err != nil {
		log.Error(err, "the windows to store do not encode")
	}
	sent, stopped := 0, false
	post := func() {
		if len(batch) == 0 {
			return
		}
		if err := c.Sink.Post(ctx, batch); err != nil {
			log.Error(err, "held windows could not be sent; kept", "records", len(batch))
			keep, stopped = append(keep, inBatch...), true
		} else {
			sent += len(batch)
			c.Metrics.Records.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster).Add(float64(len(batch)))
			for _, w := range lateIn {
				marked[w]++
				st.loop.win.Whole = st.loop.win.Whole.add(w)
				st.loop.whole = st.loop.whole.add(w)
			}
			c.Metrics.SentWhole.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster).Add(float64(len(lateIn)))
		}
		batch, inBatch, lateIn = nil, nil, nil
	}
	for i, h := range st.loop.win.Held {
		start := time.Unix(h.Window, 0).UTC()
		if !start.Before(ws) || stopped || sent+len(batch) >= flushPerAttempt {
			keep = append(keep, h)
			continue
		}
		k := h.key()
		l, listed := res.Listings[k]
		_, known := s.names[h.Project]
		readable := known && (!on || (listed && l.Err == nil))
		expired := ws.Sub(start) > holdFor || i < full
		if (!readable || inst.wait) && !expired {
			keep = append(keep, h)
			continue
		}
		p := part{key: k, q: h.Quantities}
		recs := s.whole(p, start)
		if !readable {
			recs, lateIn = s.late(p, start), append(lateIn, start)
		} else if on && !whole[k] {
			// The tags are those of now. Only resources that existed in that window share in its total.
			var then []openstack.Resource
			for _, r := range l.Resources {
				if !r.Created.IsZero() && r.Created.Before(start.Add(c.Cfg.Interval)) {
					then = append(then, r)
				}
			}
			if split, ok := s.split(p, start, then); ok {
				recs = split
			} else {
				exceeded(k.Service)
			}
		}
		batch, inBatch = append(batch, recs...), append(inBatch, h)
		if len(batch) >= flushBatch {
			post()
		}
	}
	post()
	for w, n := range marked {
		log.Error(errors.New("the tags of the resources could not be read in time"), "held totals sent whole on their project; they are not split later",
			"heldWindow", w.Format(time.RFC3339), "parts", n)
	}
	if sent > 0 {
		log.Info("held windows sent", "records", sent, "partsLeft", len(keep))
	}
	st.loop.win.Held = addHeld(nil, keep)
}

func (c *Collector) resourcesOfOthers(tenant, key string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for k, v := range c.resources[tenant] {
		if k != key {
			n += v
		}
	}
	return n
}

func (c *Collector) setResources(tenant, key string, n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.resources == nil {
		c.resources = map[string]map[string]int{}
	}
	if c.resources[tenant] == nil {
		c.resources[tenant] = map[string]int{}
	}
	c.resources[tenant][key] = n
}

// resourceOptions says what to list, nil when only the totals are wanted.
func (c *Collector) resourceOptions() *openstack.ResourceOptions {
	rr := c.Cfg.ResourceRecords
	if !rr.Enabled {
		return nil
	}
	o := &openstack.ResourceOptions{Max: rr.MaxPerTenant, MetadataKeys: map[string]bool{}}
	for _, k := range rr.MetadataKeys {
		o.MetadataKeys[k] = true
	}
	if rr.Published != nil {
		for k := range c.published {
			o.MetadataKeys[k] = true
		}
		if c.published == nil {
			o.KeysErr = fmt.Errorf("the list of tag keys %s/%s could not be read yet", rr.Published.Namespace, rr.Published.Name)
		}
	}
	return o
}

// ParseTagKeys reads a published key list. An entry that is no tag key, or is reserved, is left out.
func ParseTagKeys(raw string) map[string]bool {
	out := map[string]bool{}
	for _, k := range strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r' }) {
		if tags.ValidKey(k) && !tags.Reserved[k] {
			out[k] = true
		}
	}
	return out
}
