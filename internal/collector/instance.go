package collector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
	"github.com/krateo-platformops/cmp-usage-collector/internal/tags"
)

// The blueprint instance an installation belongs to: the one object of Cfg.Instance's kind in the namespace its Keystone runs in. Its UID
// is the composition_id of every record of the installation. It is read when the child is open anyway (bootstrap, rotation) and kept as
// an annotation on the stored reader credential, so a routine collection opens no child.

// What is known about the instance (status and metric).
const (
	InstanceKnown     = "known"
	InstanceNone      = "none"      // the child holds no such object: the installation belongs to no instance
	InstanceAmbiguous = "ambiguous" // it holds several
	InstanceRefused   = "refused"   // the child does not let the credential look
	InstanceUnknown   = "unknown"   // it could not be asked yet: with records per resource the windows are held, without them they are sent without it
)

var instanceStates = []string{InstanceKnown, InstanceNone, InstanceAmbiguous, InstanceRefused, InstanceUnknown}

// childAsk bounds what an installation's child is asked beyond its admin credential: a child that hangs must not use up the time of the
// collection.
const childAsk = 10 * time.Second

type instance struct {
	state string
	uid   string
	wait  bool // the windows wait for it (never without records per resource)
}

// instanceFrom reads the annotation: a state, or the UID itself.
func instanceFrom(v string) instance {
	switch v {
	case "":
		return instance{state: InstanceUnknown, wait: true}
	case InstanceNone, InstanceAmbiguous, InstanceRefused:
		return instance{state: v}
	}
	return instance{state: InstanceKnown, uid: v}
}

// lookupInstance asks an open child. An error means that it could not be asked.
func (c *Collector) lookupInstance(ctx context.Context, sess child.Session, in discovery.Install) (string, error) {
	list, err := sess.Instances(ctx, in.Namespace, c.Cfg.Instance)
	switch {
	case errors.Is(err, child.ErrForbidden):
		return InstanceRefused, nil
	case err != nil:
		return "", err
	case len(list) == 0:
		return InstanceNone, nil
	case len(list) > 1:
		return InstanceAmbiguous, nil
	}
	return list[0].UID, nil
}

// findInstance opens the child for the instance alone: once per installation after an upgrade, and while it could not be asked.
func (c *Collector) findInstance(ctx context.Context, ch discovery.Child, in discovery.Install, log logr.Logger) string {
	ctx, cancel := context.WithTimeout(ctx, childAsk)
	defer cancel()
	c.Metrics.KubeconfigReads.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, "instance").Inc()
	sess, err := c.Child.Open(ctx, ch)
	v := ""
	if err == nil {
		v, err = c.lookupInstance(ctx, sess, in)
	}
	if err != nil {
		log.Error(err, "the blueprint instance could not be read; it is read again next window")
		return ""
	}
	if err := c.Readers.Annotate(ctx, readerKey(ch, in), map[string]string{annInstance: v}); err != nil {
		log.Error(err, "the blueprint instance could not be stored; it is read again")
	}
	return v
}

// refreshPublished reads the published list of tag keys. A list that does not exist holds no key; one that cannot be read leaves what was
// known, and nothing known means that nobody can say which metadata is a tag.
func (c *Collector) refreshPublished(ctx context.Context) {
	p := c.Cfg.ResourceRecords.Published
	if !c.Cfg.ResourceRecords.Enabled || p == nil {
		return
	}
	var cm corev1.ConfigMap
	err := c.Host.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: p.Name}, &cm)
	switch {
	case err == nil:
		c.setPublished(ParseTagKeys(cm.Data[p.Key]))
	case apierrors.IsNotFound(err):
		c.setPublished(map[string]bool{})
	default:
		c.Log.Error(err, "the published list of tag keys could not be read", "keptKeys", len(c.publishedKeys()), "known", c.publishedKeys() != nil)
	}
}

func (c *Collector) setPublished(keys map[string]bool) {
	c.mu.Lock()
	c.published = keys
	c.mu.Unlock()
}

// publishedKeys are not changed once read: a new list is a new map.
func (c *Collector) publishedKeys() map[string]bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.published
}

// condition is something to report on the instance. mark is empty while it does not hold; otherwise it changes when the content does.
type condition struct {
	key, mark, raised, cleared, message string
	ended                               string // the message when it no longer holds: it names what is over
}

func windowsText(w *WholeParts) string {
	from, to := w.FirstWindow.UTC().Format(time.RFC3339), w.LastWindow.UTC().Format(time.RFC3339)
	if from == to {
		return from
	}
	return from + " to " + to
}

// conditions are what holds after an attempt. all is false when a part could not be measured: then only what was lost or sent whole is certain, and
// nothing else is said to have started, changed or ended.
func (c *Collector) conditions(st *InstallState, f findings, all bool) []condition {
	var out []condition
	add := func(key, raised, cleared, mark, message, ended string) {
		out = append(out, condition{key: key, mark: mark, raised: raised, cleared: cleared, message: message, ended: ended})
	}
	// The end of a condition that only records per resource can have may be that they were switched off.
	sent, readable, fits := "All tags are sent again.", "The tags of all services can be read again.", "All resources are recorded one by one again."
	if !c.Cfg.ResourceRecords.Enabled {
		sent = "All tags of the projects are sent again."
		readable = "Resources are no longer recorded one by one, so their tags are not read any more."
		fits = "Resources are no longer recorded one by one, so the maximum does not apply any more."
	}
	mark := ""
	if f.dropped.Total() > 0 {
		var parts []string
		for r, n := range f.dropped {
			parts = append(parts, fmt.Sprintf("%s: %d", r, n))
		}
		sort.Strings(parts)
		mark = strings.Join(parts, ", ")
	}
	add("tags", "UsageTagsNotSent", "UsageTagsSent", mark, fmt.Sprintf("Some tags are left out of the usage records (%s). Reasons: reserved = a key of the platform; key = not letters, digits, dots, - and _ up to 63; "+
		"value = longer than %d or not plain text; duplicate = the same key twice; too_many = more than %d on one resource.", mark, tags.MaxValueLen, tags.MaxPerRecord), sent)
	var svc []string
	for s := range f.unreadable {
		svc = append(svc, s)
	}
	sort.Strings(svc)
	mark = strings.Join(svc, ", ")
	add("unreadable", "UsageTagsUnreadable", "UsageTagsReadable", mark,
		fmt.Sprintf("The tags of these services cannot be read: %s. Their usage is kept and sent once they can; after %s it is recorded as a whole on the project.", mark, holdFor), readable)
	mark = ""
	if f.over > 0 {
		mark = fmt.Sprint(f.over)
	}
	add("limit", "UsageResourceLimit", "UsageResourceLimitCleared", mark,
		fmt.Sprintf("More resources than the platform records one by one (%d per tenant): %s totals of a project and service are recorded as a whole, without the tags of their resources. No usage is missing.",
			c.Cfg.ResourceRecords.MaxPerTenant, mark), fits)
	mark = ""
	if st.loop.lost > 0 {
		mark = "lost"
	}
	if !all {
		out = nil
	}
	whole, msg, ended := "", "", fmt.Sprintf("Tenant %s: no further usage had to be recorded as a whole.", st.Tenant)
	if w := st.loop.whole; w != nil {
		whole = "whole"
		msg = fmt.Sprintf("Tenant %s: the tags of the resources could not be read in time. The usage of the window %s is recorded as a whole on its project, without them, and is not split later. No usage is missing.",
			st.Tenant, windowsText(w))
	} else if w := st.loop.win.Whole; w != nil {
		ended = fmt.Sprintf("Tenant %s: no further usage had to be recorded as a whole. The windows recorded so far: %s.", st.Tenant, windowsText(w))
	}
	add("whole", "UsageNotSplit", "UsageSplitAgain", whole, msg, ended)
	mark2, msg2 := "", ""
	if g := st.loop.gap; g.to != 0 {
		mark2 = iso(g.from) + "/" + iso(g.to)
		msg2 = fmt.Sprintf("Tenant %s: usage between %s and %s could not be measured at the time.", st.Tenant, iso(g.from), iso(g.to))
		if g.minimum > 0 {
			msg2 += " For a part of it the least that is certain was recorded afterwards: what was created and deleted in between is not included."
		}
		if g.final > 0 {
			msg2 += " A part of it is not recorded and is missing from the costs."
		}
	}
	add("gap", "UsageGap", "UsageGapEnded", mark2, msg2, fmt.Sprintf("Tenant %s: usage is measured again. What was said about earlier windows stays true.", st.Tenant))
	add("lost", "UsageNotDelivered", "UsageDeliveredAgain", mark, "Usage that was held is lost and is missing from the costs.",
		"No further usage was lost. What was lost before stays missing from the costs.")
	return out
}

// report writes one Event per condition that started, changed or ended since the last report, about the instance. It opens the child only
// then. It returns whether anything new was reported.
func (c *Collector) report(ctx context.Context, ch discovery.Child, in discovery.Install, ws time.Time, st *InstallState, inst instance, conds []condition, log logr.Logger) bool {
	if inst.uid == "" {
		return false
	}
	var due []condition
	for _, cd := range conds {
		if st.loop.win.Reported[cd.key] != cd.mark {
			due = append(due, cd)
		}
	}
	if len(due) == 0 {
		return false
	}
	count := func(result string, n int) {
		c.Metrics.Events.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, result).Add(float64(n))
	}
	c.Metrics.KubeconfigReads.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, "event").Inc()
	sess, err := c.Child.Open(ctx, ch)
	var list []child.Instance
	if err == nil {
		list, err = sess.Instances(ctx, in.Namespace, c.Cfg.Instance)
	}
	if err != nil {
		count("failed", len(due))
		log.Error(err, "conditions not reported on the instance; tried again next window", "conditions", len(due))
		return false
	}
	var target *child.Instance
	for i := range list {
		if list[i].UID == inst.uid {
			target = &list[i]
		}
	}
	if target == nil {
		// The instance was replaced: forget it, the next window reads the new one.
		if err := c.Readers.Annotate(ctx, readerKey(ch, in), map[string]string{annInstance: ""}); err != nil && !errors.Is(err, store.ErrMissing) {
			log.Error(err, "the replaced instance could not be forgotten")
		}
		count("failed", len(due))
		return false
	}
	changed := false
	for _, cd := range due {
		h := sha256.Sum256([]byte(inst.uid + "\x00" + cd.key + "\x00" + cd.mark + "\x00" + ws.Format(time.RFC3339)))
		e := child.Event{Instance: *target, Name: "cuc-" + hex.EncodeToString(h[:10]), Warning: true, Reason: cd.raised, Message: cd.message, Time: c.now()}
		if cd.mark == "" {
			e.Warning, e.Reason, e.Message = false, cd.cleared, cd.ended
		}
		err := sess.CreateEvent(ctx, e)
		switch {
		case err == nil:
			count("written", 1)
		case errors.Is(err, child.ErrForbidden):
			// Not allowed is an answer: the condition stays visible in /status and the metrics, and nothing is asked for.
			count("refused", 1)
			log.Error(err, "the child does not let the collector write Events", "reason", e.Reason)
		default:
			count("failed", 1)
			log.Error(err, "condition not reported on the instance; tried again next window", "reason", e.Reason)
			continue
		}
		changed = true
		if cd.mark == "" {
			delete(st.loop.win.Reported, cd.key)
			continue
		}
		if st.loop.win.Reported == nil {
			st.loop.win.Reported = map[string]string{}
		}
		st.loop.win.Reported[cd.key] = cd.mark
	}
	return changed
}

func (c *Collector) show(ch discovery.Child, st *InstallState, inst instance, f findings) {
	l := []string{ch.Tenant, ch.HostNamespace, ch.VCluster}
	with := func(v string) []string { return append(append([]string{}, l...), v) }
	for _, r := range []string{tags.ReasonReserved, tags.ReasonKey, tags.ReasonValue, tags.ReasonDuplicate, tags.ReasonTooMany} {
		c.Metrics.TagsNotSent.WithLabelValues(with(r)...).Set(float64(f.dropped[r]))
	}
	for _, s := range instanceStates {
		c.Metrics.Instance.WithLabelValues(with(s)...).Set(b2f(s == inst.state))
	}
	c.Metrics.Resources.WithLabelValues(l...).Set(float64(f.resources))
	c.Metrics.OverLimit.WithLabelValues(l...).Set(float64(f.over))
	c.showHeld(ch, st)
	c.mu.Lock()
	defer c.mu.Unlock()
	st.Instance, st.CompositionID, st.Resources, st.PartsOverLimit = inst.state, inst.uid, f.resources, f.over
	st.SentWhole = st.loop.win.Whole
	st.TagsNotSent = map[string]int{}
	for r, n := range f.dropped {
		st.TagsNotSent[r] = n
	}
}

func (c *Collector) showHeld(ch discovery.Child, st *InstallState) {
	c.Metrics.Held.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster).Set(float64(len(st.loop.win.Held)))
	c.mu.Lock()
	defer c.mu.Unlock()
	st.HeldParts, st.HeldSince = len(st.loop.win.Held), nil
	if len(st.loop.win.Held) > 0 {
		t := time.Unix(st.loop.win.Held[0].Window, 0).UTC()
		st.HeldSince = &t
	}
}
