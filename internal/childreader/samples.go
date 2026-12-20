package childreader

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// One-minute utilization samples.
//
// The compute feed already samples a child every poll and integrates the samples into the billing window. The same samples, folded into
// windows of Config.SampleWindow by a second Accumulator, are the one-minute series: the same arithmetic (a level held over the time it
// covers, time-weighted over the whole minute), only a shorter window. They are posted to POST /v1/samples, a monitoring series that
// showback never rates, so the billing window and the rows it writes are exactly what they were without it.
//
// A minute is written only when this one process covered all of it. A minute that two holders of the sampling lease covered in pieces,
// or that was only partly sampled, would be a fraction of its true value: it is not written (and counted), never filled in.

// SampleRows are the sample rows of one closed minute: the tenant's total per metric (composition_id empty, the unclassified sum over every
// pod and claim the child listed) and, per composition, the sum of its resources. Usage no composition owns is in the total only. The
// storage classes of a composition's claims are summed.
func SampleRows(c Closed, tenant, source string) []showback.SampleRow {
	units := map[string]string{MetricCPU: UnitCore, MetricMemory: UnitGiB, MetricPVC: UnitGiB}
	var out []showback.SampleRow
	for _, m := range []string{MetricCPU, MetricMemory, MetricPVC} {
		out = append(out, showback.SampleRow{Feed: showback.FeedCompute, Tenant: tenant, Metric: m, Unit: units[m], Minute: c.Start, Quantity: c.Observed[m], Source: source})
	}
	type key struct{ comp, metric string }
	sum := map[key]float64{}
	for _, r := range c.Rows {
		if r.Bucket.CompositionID == "" {
			continue
		}
		sum[key{r.Bucket.CompositionID, r.Metric}] += r.Quantity
	}
	keys := make([]key, 0, len(sum))
	for k := range sum {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].comp != keys[j].comp {
			return keys[i].comp < keys[j].comp
		}
		return keys[i].metric < keys[j].metric
	})
	for _, k := range keys {
		out = append(out, showback.SampleRow{Feed: showback.FeedCompute, Tenant: tenant, CompositionID: k.comp, Metric: k.metric, Unit: units[k.metric], Minute: c.Start, Quantity: sum[k], Source: source})
	}
	return out
}

// flushSamples posts the closed minutes of a child. A transient failure keeps the minutes for the next poll until they are older than
// three late limits, then drops them (counted); a refusal is not retried.
func (r *Reader) flushSamples(ctx context.Context, st *childState, tenant string, now time.Time) {
	st.mu.Lock()
	pending := st.spending
	st.spending = nil
	st.mu.Unlock()
	if len(pending) == 0 {
		return
	}
	var keep []Closed
	for i, c := range pending {
		if !c.Whole() {
			r.Metrics.samplesSkip.WithLabelValues("partial").Inc()
			continue
		}
		if r.Cfg.DryRun {
			continue
		}
		rows := SampleRows(c, tenant, r.Cfg.Source)
		err := r.postSampleBatches(ctx, rows)
		if err == nil {
			r.Metrics.samplesW.Add(float64(len(rows)))
			continue
		}
		var perm *showback.PermanentError
		if errors.As(err, &perm) {
			r.Metrics.samplesSkip.WithLabelValues("refused").Inc()
			r.Log.Error(err, "showback refused the samples; not retried", "tenant", tenant, "minute", c.Start)
			continue
		}
		if now.After(c.End.Add(3 * r.Cfg.MaxLate)) {
			r.Metrics.samplesSkip.WithLabelValues("dropped").Inc()
			r.Log.Error(err, "samples dropped after the late limit", "tenant", tenant, "minute", c.Start)
			continue
		}
		keep = append(keep, pending[i])
	}
	if len(keep) > 0 {
		st.mu.Lock()
		st.spending = append(keep, st.spending...)
		st.mu.Unlock()
	}
}

func (r *Reader) postSampleBatches(ctx context.Context, rows []showback.SampleRow) error {
	const batch = 500
	for len(rows) > 0 {
		n := min(batch, len(rows))
		if err := r.Sink.PostSamples(ctx, rows[:n]); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}
