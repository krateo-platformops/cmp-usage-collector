package childreader

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/tags"
)

// Order tags: the labels of a child's composition whose keys are on the published list of tag keys go on what the composition costs,
// its compute records and its ledger entries (docs/child-reader.md, "Tags of an order").

// MaxOrderTags is the most tags of one composition that are sent: what showback takes on a ledger entry. It holds for the compute
// records too, so that a tag covers all of a composition's costs or none of them.
const MaxOrderTags = 16

// TagKeysRef names the ConfigMap key of this cluster that holds the published tag keys.
type TagKeysRef struct{ Namespace, Name, Key string }

// ParseTagKeysRef reads "<namespace>/<name>/<key>"; "" is nil (order tags off).
func ParseTagKeysRef(s string) (*TagKeysRef, error) {
	if s == "" {
		return nil, nil
	}
	p := strings.Split(s, "/")
	if len(p) != 3 || p[0] == "" || p[1] == "" || p[2] == "" {
		return nil, fmt.Errorf("order tag keys %q is not <namespace>/<name>/<key>", s)
	}
	return &TagKeysRef{Namespace: p[0], Name: p[1], Key: p[2]}, nil
}

// TagKeysReader is the part of a Parent that reads the published tag keys, in the order of the list.
type TagKeysReader interface {
	TagKeys(ctx context.Context) ([]string, error)
}

// ResourceTagsChecker is the part of a Sink that says whether showback takes tags on a ledger entry (showback.Client).
type ResourceTagsChecker interface {
	CheckResourceTags(ctx context.Context) (capabilities string, err error)
}

// TagKeys implements TagKeysReader: a get of one ConfigMap by name. One that does not exist holds no key.
func (p *KubeParent) TagKeys(ctx context.Context) ([]string, error) {
	if p.TagKeysFrom == nil {
		return nil, errors.New("no list of tag keys is configured")
	}
	cm, err := p.CS.CoreV1().ConfigMaps(p.TagKeysFrom.Namespace).Get(ctx, p.TagKeysFrom.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the list of tag keys %s/%s: %w", p.TagKeysFrom.Namespace, p.TagKeysFrom.Name, err)
	}
	return tags.KeyList(cm.Data[p.TagKeysFrom.Key]), nil
}

// orderTagState is what the last refreshes said.
type orderTagState struct {
	// keys is the published list, in its order; keysKnown is false until it was read once.
	keys      []string
	keysKnown bool
	// ledger: showback takes tags on a ledger entry; ledgerKnown is false until it has answered once.
	ledger, ledgerKnown bool
	// caps is showback's last answer (GET /v1/capabilities).
	caps string
}

// refreshOrderTags reads the key list and asks showback whether a ledger entry may carry tags. A read that fails keeps what was known.
func (r *Reader) refreshOrderTags(ctx context.Context, now time.Time) {
	if !r.Cfg.OrderTags {
		return
	}
	r.mu.Lock()
	s := r.orderTags
	r.mu.Unlock()

	var keys []string
	err := errors.New("the parent reader cannot read the list of tag keys")
	if p, ok := r.Parent.(TagKeysReader); ok {
		keys, err = p.TagKeys(ctx)
	}
	if err == nil {
		s.keys, s.keysKnown = keys, true
	} else {
		r.Metrics.refreshFail("tag_keys")
	}
	if log, since := r.gate("tag_keys", err != nil, now); log {
		r.Log.Error(err, "cannot read the list of tag keys; the known keys stay in use (without any, usage is recorded without tags)", "known", s.keysKnown, "keys", len(s.keys), "since", since.Round(time.Second).String())
	}
	// Not an error: a list may be emptied on purpose. But every order loses its tags by it, so it is said.
	if log, since := r.gate("tag_keys_empty", s.keysKnown && len(s.keys) == 0, now); log {
		r.Log.Info("the list of tag keys holds no key (its ConfigMap or the key in it is missing, or it is empty): no order gets tags, and open ledger entries lose theirs", "since", since.Round(time.Second).String())
	}

	if !r.Cfg.DryRun {
		caps, err := "", errors.New("the sink cannot be asked")
		if c, ok := r.Sink.(ResourceTagsChecker); ok {
			caps, err = c.CheckResourceTags(ctx)
		}
		var below *showback.ResourceTagsBelowFloorError
		switch {
		case err == nil:
			s.ledger, s.ledgerKnown, s.caps = true, true, caps
		case errors.As(err, &below):
			s.ledger, s.ledgerKnown, s.caps = false, true, caps
		default:
			r.Metrics.refreshFail("resource_tags")
		}
		if log, since := r.gate("resource_tags", below != nil, now); log {
			r.Log.Info("ledger entries (external resources) are sent without the tags of the order; compute records carry them", "reason", below.Error(), "since", since.Round(time.Second).String())
		}
		if log, since := r.gate("resource_tags_unknown", err != nil && below == nil, now); log {
			r.Log.Error(err, "showback could not be asked whether ledger entries take tags; what was known stays in use", "known", s.ledgerKnown, "ledgerTags", s.ledger, "since", since.Round(time.Second).String())
		}
	}
	r.mu.Lock()
	r.orderTags = s
	r.mu.Unlock()
	r.Metrics.setOrderTags(len(s.keys), s.ledger)
}

// orderTagsOf returns the tags of every composition of a snapshot by its id (an entry without tags for one that has none), and how many
// were left out by reason. nil: not known (order tags off, or the list was never read).
func (r *Reader) orderTagsOf(comps []unstructured.Unstructured) (byID map[string]map[string]string, ledger, ledgerKnown bool, left tags.Dropped) {
	r.mu.Lock()
	s := r.orderTags
	r.mu.Unlock()
	if !r.Cfg.OrderTags || !s.keysKnown {
		return nil, s.ledger, s.ledgerKnown, nil
	}
	byID, left = make(map[string]map[string]string, len(comps)), tags.Dropped{}
	for i := range comps {
		t, l := tags.FromLabels(comps[i].GetLabels(), s.keys, MaxOrderTags)
		left.Add(l)
		byID[string(comps[i].GetUID())] = t
	}
	return byID, s.ledger, s.ledgerKnown, left
}

// noteLeftOut reports, at first and then once an hour, that tags of a child's orders are not sent: how many and why, never key or value.
func (r *Reader) noteLeftOut(child Child, left tags.Dropped, now time.Time) {
	if !r.Cfg.OrderTags {
		return
	}
	for reason, n := range left {
		r.Metrics.orderTagsLeft(reason, n)
	}
	if log, since := r.gate("order_tags_left/"+child.UID, left.Total() > 0, now); log {
		why := make([]string, 0, len(left))
		for reason, n := range left {
			why = append(why, fmt.Sprintf("%s=%d", reason, n))
		}
		sort.Strings(why)
		r.Log.Info("tags of orders that are not sent", "tenant", child.Tenant, "byReason", strings.Join(why, ","), "since", since.Round(time.Second).String())
	}
}

// tagLedger puts the tags on the ledger rows of a snapshot. Off, or a showback that does not take them: none. Not known yet (the list or
// showback could not be read since the start): a row keeps the tags its open entry has, so that nothing comes and goes with a restart.
// Tags that showback refused are not tried again.
func (r *Reader) tagLedger(st *childState, ext *externalSnapshot, byID map[string]map[string]string, ledger, ledgerKnown bool) {
	if !r.Cfg.OrderTags {
		return
	}
	r.forgetRefused(st, byID)
	for i := range ext.rows {
		d := &ext.rows[i]
		switch {
		case ledgerKnown && !ledger:
		case byID == nil || !ledgerKnown:
			d.keepTags = true
		default:
			if t := byID[d.rev.CompositionID]; st.refusedTags[tagSet(t)] == 0 {
				d.rev.Tags = t
			}
		}
	}
}

// reasonRefused: showback refused the tags on a ledger entry, which was then sent without them. Compute records carry them.
const reasonRefused = "refused"

// tagSet is the identity of a set of tags ("" for none).
func tagSet(t map[string]string) string {
	keys := make([]string, 0, len(t))
	for k := range t {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k + "\x00" + t[k] + "\x00")
	}
	return b.String()
}

// forgetRefused drops the refused sets that no order has any more, and all of them when showback answers differently about what it takes.
func (r *Reader) forgetRefused(st *childState, byID map[string]map[string]string) {
	r.mu.Lock()
	caps := r.orderTags.caps
	r.mu.Unlock()
	if st.refusedBy != caps {
		st.refusedTags, st.refusedBy = nil, caps
	}
	if byID == nil || len(st.refusedTags) == 0 {
		return
	}
	live := map[string]bool{}
	for _, t := range byID {
		live[tagSet(t)] = true
	}
	for s := range st.refusedTags {
		if !live[s] {
			delete(st.refusedTags, s)
		}
	}
}

// noteRefused reports, at first and then once an hour, how many tags of a child's orders are not on its ledger entries because showback
// refused them; never key or value, nor showback's answer, which names the key.
func (r *Reader) noteRefused(st *childState, child Child, byID map[string]map[string]string, now time.Time) {
	if !r.Cfg.OrderTags {
		return
	}
	orders := map[string]int{}
	for _, t := range byID {
		orders[tagSet(t)]++
	}
	n := 0
	for s, size := range st.refusedTags {
		n += size * max(1, orders[s]) // 1: an entry that ended had them
	}
	if n > 0 {
		r.Metrics.orderTagsLeft(reasonRefused, n)
	}
	if log, since := r.gate("order_tags_refused/"+child.UID, n > 0, now); log {
		r.Log.Info("showback refused tags of orders on ledger entries; the entries are sent without them, compute records carry them", "tenant", child.Tenant, "tags", n, "since", since.Round(time.Second).String())
	}
}

func refusedByShowback(err error) bool {
	var perm *showback.PermanentError
	return errors.As(err, &perm) && perm.Status == http.StatusBadRequest
}

// postLedger posts one batch of revisions. showback refuses a batch whole, so a tag it does not take would cost every entry of the batch:
// then each set of tags is posted by itself, and one that is refused again is left off. An entry that is already open like that is not
// sent a second time. refused: the sets that were left off, and how many tags each has. A refusal that is not about tags stays an error.
func (r *Reader) postLedger(ctx context.Context, revs, open []showback.ResourceRevision) (refused map[string]int, err error) {
	err = r.Sink.PostResources(ctx, revs)
	if !refusedByShowback(err) {
		return nil, err
	}
	var order []string
	sets := map[string][]showback.ResourceRevision{}
	for _, rev := range revs {
		s := tagSet(rev.Tags)
		if sets[s] == nil {
			order = append(order, s)
		}
		sets[s] = append(sets[s], rev)
	}
	if len(order) == 1 && order[0] == "" {
		return nil, err
	}
	openBy := make(map[string]showback.ResourceRevision, len(open))
	for _, o := range open {
		openBy[o.Key()] = o
	}
	refused = map[string]int{}
	var failed error
	for _, s := range order {
		if len(order) > 1 {
			err = r.Sink.PostResources(ctx, sets[s])
		}
		if s != "" && refusedByShowback(err) {
			size := len(sets[s][0].Tags)
			var bare []showback.ResourceRevision
			for _, rev := range sets[s] {
				rev.Tags = nil
				if o, ok := openBy[rev.Key()]; ok && rev.EndedAt == nil && sameRevision(o, rev) {
					continue
				}
				bare = append(bare, rev)
			}
			err = nil
			if len(bare) > 0 {
				err = r.Sink.PostResources(ctx, bare)
			}
			if err == nil {
				refused[s] = size
			}
		}
		switch {
		case err == nil:
		case !refusedByShowback(err):
			return refused, err
		case failed == nil:
			failed = err
		}
	}
	return refused, failed
}
