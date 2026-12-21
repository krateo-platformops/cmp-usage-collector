// host-meter: the child reader and the sandbox meter of cmp-usage-collector.
//
//	host-meter child-reader  read each tenant child through the read-only credential its
//	                         SelfserviceKrateo publishes (status.childAccess), post compute rows
//	                         (source host-meter), resource ledger revisions, observed totals and
//	                         heartbeats to showback
//	host-meter sandbox       meter the sandbox run namespaces on the host cluster (platform
//	                         stamped), post to showback as source=host-meter
//
// Both are read-only toward the clusters they read.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/childreader"
	"github.com/krateo-platformops/cmp-usage-collector/internal/lease"
	"github.com/krateo-platformops/cmp-usage-collector/internal/sandbox"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

const (
	serviceName  = "cmp-usage-collector"
	envVarPrefix = "CMP_USAGE_COLLECTOR"
)

// build is stamped at link time (-ldflags "-X main.build=...").
var build = "dev"

func e(name string) string { return envVarPrefix + "_" + name }

var sandboxMetrics = []string{childreader.MetricCPU, childreader.MetricMemory, childreader.MetricPVC}

func main() {
	if len(os.Args) < 2 || (os.Args[1] != "child-reader" && os.Args[1] != "sandbox") {
		fmt.Fprintln(os.Stderr, "usage: host-meter child-reader|sandbox [flags]")
		os.Exit(2)
	}
	mode := os.Args[1]
	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	debug := fs.Bool("debug", env.Bool(e("DEBUG"), false), "Debug logging.")
	metricsAddr := fs.String("metrics-addr", env.String(e("HOST_METER_METRICS_ADDR"), ":8080"), "Address of /metrics and /healthz.")
	showbackURL := fs.String("showback-url", env.String(e("SHOWBACK_URL"), ""), "showback base URL (required).")
	tokenFile := fs.String("showback-token-file", env.String(e("SHOWBACK_TOKEN_FILE"), "/var/run/secrets/showback/token"), "Projected ServiceAccount token (audience showback) sent to showback as a Bearer token, re-read on every request. Empty: send none.")
	org := fs.String("org", env.String(e("ORG"), "default"), "UsageRecord.org.")
	source := fs.String("source", env.String(e("HOST_METER_SOURCE"), "host-meter"), "UsageRecord.source of the compute rows.")
	interval := fs.Duration("interval", env.Duration(e("HOST_METER_INTERVAL"), 5*time.Minute), "Usage window.")
	grace := fs.Duration("grace", env.Duration(e("HOST_METER_GRACE"), 90*time.Second), "How long after a window ends it is closed.")
	maxLate := fs.Duration("max-late", env.Duration(e("HOST_METER_MAX_LATE"), 10*time.Minute), "How long an unclosable window is retried before it is a counted gap.")
	samples := fs.Bool("samples", env.Bool(e("HOST_METER_SAMPLES"), false), "Child reader: also post one-minute utilization samples (POST /v1/samples), a monitoring series showback never rates; the billing window is unchanged. Needs a showback that announces usageSamples.")
	dryRun := fs.Bool("dry-run", env.Bool(e("HOST_METER_DRY_RUN"), false), "Compute and log, post nothing.")
	httpTimeout := fs.Duration("http-timeout", env.Duration(e("HTTP_TIMEOUT"), 15*time.Second), "Timeout of each showback request.")
	indexNS := fs.String("index-namespace", env.String(e("HOST_METER_INDEX_NAMESPACE"), blueprintindex.Namespace), "Namespace of the blueprint records.")
	// child reader
	poll := fs.Duration("poll", env.Duration(e("CHILD_READER_POLL"), time.Minute), "Period of one child's snapshot.")
	jitter := fs.Duration("jitter", env.Duration(e("CHILD_READER_JITTER"), 10*time.Second), "Random delay added to each child's period.")
	refresh := fs.Duration("refresh", env.Duration(e("CHILD_READER_REFRESH"), time.Minute), "How often children, meter definitions and blueprint records are re-read.")
	concurrency := fs.Int("concurrency", env.Int(e("CHILD_READER_CONCURRENCY"), 4), "Snapshots running at once.")
	childTimeout := fs.Duration("child-timeout", env.Duration(e("CHILD_READER_TIMEOUT"), 20*time.Second), "Timeout of each request to a child API server.")
	compKind := fs.String("composition-kind", env.String(e("CHILD_READER_COMPOSITION_KIND"), "SelfserviceKrateo"), "Kind (group composition.krateo.io) of the parent composition that publishes status.childAccess.")
	platformNS := fs.String("child-platform-namespace", env.String(e("CHILD_READER_PLATFORM_NAMESPACE"), ""), "Legacy single child namespace; added to --child-platform-namespaces when set.")
	platformNSList := fs.String("child-platform-namespaces", env.String(e("CHILD_READER_PLATFORM_NAMESPACES"), strings.Join(childreader.DefaultPlatformNamespaces, ",")), "Comma-separated child namespaces whose pods are the child composition itself.")
	platformBP := fs.String("child-platform-blueprint", env.String(e("CHILD_READER_PLATFORM_BLUEPRINT"), "selfservice-krateo"), "Blueprint the child's own pods are attributed to.")
	// sandbox
	metricSet := fs.String("metrics", env.String(e("HOST_METER_METRICS"), strings.Join(sandboxMetrics, ",")), "Emitted metrics of the sandbox meter, comma-separated; emit only metrics that have a price row.")
	tick := fs.Duration("tick", env.Duration(e("HOST_METER_TICK"), 30*time.Second), "Sampling period of the sandbox meter.")
	// sampler election
	leaseName := fs.String("lease-name", env.String(e("LEASE_NAME"), ""), "Name of the coordination.k8s.io Lease that elects the one process that samples. Empty: no election, this process samples.")
	leaseNS := fs.String("lease-namespace", env.String(e("LEASE_NAMESPACE"), ""), "Namespace of the Lease (the release namespace).")
	leaseID := fs.String("lease-identity", env.String(e("LEASE_IDENTITY"), ""), "Identity of this process in the election (the pod name).")
	leaseDur := fs.Duration("lease-duration", env.Duration(e("LEASE_DURATION"), lease.DefaultLeaseDuration), "How long a holder that stops renewing keeps the Lease.")
	leaseRenew := fs.Duration("lease-renew-deadline", env.Duration(e("LEASE_RENEW_DEADLINE"), lease.DefaultRenewDeadline), "How long a holder keeps trying to renew before it gives the Lease up.")
	leaseRetry := fs.Duration("lease-retry-period", env.Duration(e("LEASE_RETRY_PERIOD"), lease.DefaultRetryPeriod), "How often a standby tries to take the Lease.")
	_ = fs.Parse(os.Args[2:])

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	log := logr.FromSlogHandler(slog.New(logging.NewOTelHandler(level, os.Stderr, serviceName)).Handler())
	ctrl.SetLogger(log)
	fail := func(err error, msg string) {
		log.Error(err, msg)
		os.Exit(1)
	}
	if err := validate(*showbackURL, *dryRun, *interval, *poll, *concurrency); err != nil {
		fail(err, "invalid configuration")
	}
	set, err := parseMetrics(*metricSet)
	if err != nil {
		fail(err, "invalid configuration")
	}

	cfg, err := ctrl.GetConfig()
	if err != nil {
		fail(err, "cannot get API server config")
	}
	reg, noTenure := newRegistry()
	go serve(*metricsAddr, reg, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	sink := &showback.Client{BaseURL: *showbackURL, TokenFile: *tokenFile, HTTP: &http.Client{Timeout: *httpTimeout}}

	// A rollout makes the sampler send pieces of a window, which a showback that predates them refuses (400) and the sender would
	// drop: refuse to run against one, so the pod never becomes Ready and the rollout keeps the old pods. A showback that cannot be
	// asked (down, migrating) proves nothing and does not stop the start.
	if !*dryRun {
		checkShowback(ctx, sink, log, 30*time.Second)
		// With a Lease every record carries the epoch of the tenure (billing is fenced by it): a showback that does not take the field
		// would refuse every batch.
		if *leaseName != "" {
			checkPieceEpoch(ctx, sink, log, 30*time.Second)
		}
	}

	var sampleWindow time.Duration
	if *samples {
		if mode != "child-reader" {
			fail(errors.New("--samples applies to child-reader only"), "invalid configuration")
		}
		sampleWindow = time.Minute
		if !*dryRun {
			checkSamples(ctx, sink, log, 30*time.Second)
		}
	}

	// run is one tenure as the sampler: everything it holds is posted before it returns (SIGTERM, or the lease lost).
	run := func(ctx context.Context, since time.Time, tenure *showback.Tenure) {
		switch mode {
		case "child-reader":
			cs, err := kubernetes.NewForConfig(cfg)
			if err != nil {
				fail(err, "cannot create the client")
			}
			dyn, err := dynamic.NewForConfig(cfg)
			if err != nil {
				fail(err, "cannot create the dynamic client")
			}
			r := &childreader.Reader{
				Cfg: childreader.Config{Org: *org, Source: *source, Poll: *poll, Jitter: *jitter, Refresh: *refresh, Concurrency: *concurrency,
					Window: *interval, SampleWindow: sampleWindow, Grace: *grace, MaxLate: *maxLate, PlatformNamespaces: strings.Split(*platformNSList, ","), PlatformNamespace: *platformNS, PlatformBlueprint: *platformBP, DryRun: *dryRun, Since: since, Tenure: tenure},
				Parent:  &childreader.KubeParent{CS: cs, Dyn: dyn, Disc: cs.Discovery(), Kind: *compKind, RecordsNamespace: *indexNS},
				Open:    childreader.KubeOpener{Timeout: *childTimeout, QPS: 5, Burst: 10},
				Sink:    sink,
				Log:     log.WithName("child-reader"),
				Metrics: childreader.NewMetrics(reg),
			}
			log.Info("starting", "mode", mode, "version", build, "showback", *showbackURL, "org", *org, "poll", poll.String(), "window", interval.String(), "concurrency", *concurrency, "dryRun", *dryRun)
			r.Run(ctx)
		case "sandbox":
			kc, err := client.New(cfg, client.Options{})
			if err != nil {
				fail(err, "cannot create client")
			}
			r := &sandbox.Runner{
				Cfg:     sandbox.Config{Org: *org, Source: *source, Interval: *interval, Poll: *tick, Grace: *grace, MaxLate: *maxLate, Metrics: set, DryRun: *dryRun, Since: since, Tenure: tenure},
				Cluster: &sandbox.Kube{Reader: kc, IndexNamespace: *indexNS},
				Sink:    sink,
				Log:     log.WithName("sandbox"),
				Metrics: sandbox.NewMetrics(reg),
			}
			log.Info("starting", "mode", mode, "version", build, "showback", *showbackURL, "org", *org, "interval", interval.String(), "metrics", *metricSet, "dryRun", *dryRun)
			r.Start(ctx)
		}
	}
	if *leaseName == "" {
		run(ctx, time.Time{}, nil)
		return
	}
	if *leaseNS == "" || *leaseID == "" {
		fail(errors.New("lease-namespace and lease-identity are required with lease-name"), "invalid configuration")
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		fail(err, "cannot create the client")
	}
	// The metrics are registered once per process, so a process is the sampler for one tenure: if it loses the lease while it was
	// not asked to stop, it exits and the pod restarts as a standby.
	el := &lease.Elector{Client: cs.CoordinationV1(), Namespace: *leaseNS, Name: *leaseName, Identity: *leaseID, Log: log.WithName("lease"),
		LeaseDuration: *leaseDur, RenewDeadline: *leaseRenew, RetryPeriod: *leaseRetry, NoTenure: noTenure.Inc}
	log.Info("standing by for the sampling lease", "lease", *leaseName, "namespace", *leaseNS, "identity", *leaseID)
	if err := el.Run(ctx, func(hctx context.Context, since time.Time, _ time.Duration, tenure *showback.Tenure) {
		run(hctx, since, tenure)
		if ctx.Err() == nil {
			log.Info("sampling lease lost; exiting so the pod restarts as a standby")
			stop()
		}
	}); err != nil {
		fail(err, "sampling lease")
	}
}

// checkShowback exits when showback is definitely below the floor; an answer that is not definite is retried for up to wait, then
// logged and ignored.
func checkShowback(ctx context.Context, c *showback.Client, log logr.Logger, wait time.Duration) {
	end := time.Now().Add(wait)
	for {
		err := c.CheckUsagePieces(ctx)
		var below *showback.BelowFloorError
		switch {
		case err == nil:
			return
		case errors.As(err, &below):
			log.Error(err, "refusing to start")
			os.Exit(1)
		case ctx.Err() != nil || time.Now().After(end):
			log.Error(err, "cannot verify the showback version; starting anyway (a showback that predates usage pieces would refuse the pieces of a rollout)")
			return
		}
		time.Sleep(3 * time.Second)
	}
}

// checkPieceEpoch exits when showback definitely does not take the lease epoch of a piece (see checkShowback for the rest).
func checkPieceEpoch(ctx context.Context, c *showback.Client, log logr.Logger, wait time.Duration) {
	end := time.Now().Add(wait)
	for {
		err := c.CheckUsagePieceEpoch(ctx)
		var below *showback.PieceEpochBelowFloorError
		switch {
		case err == nil:
			return
		case errors.As(err, &below):
			log.Error(err, "refusing to start")
			os.Exit(1)
		case ctx.Err() != nil || time.Now().After(end):
			log.Error(err, "cannot verify that showback takes the lease epoch; starting anyway")
			return
		}
		time.Sleep(3 * time.Second)
	}
}

// checkSamples exits when showback definitely does not take one-minute samples; an answer that is not definite is retried for up to
// wait, then logged and ignored (the first post would be refused and counted, never lost silently).
func checkSamples(ctx context.Context, c *showback.Client, log logr.Logger, wait time.Duration) {
	end := time.Now().Add(wait)
	for {
		err := c.CheckUsageSamples(ctx)
		var below *showback.SamplesBelowFloorError
		switch {
		case err == nil:
			return
		case errors.As(err, &below):
			log.Error(err, "refusing to start")
			os.Exit(1)
		case ctx.Err() != nil || time.Now().After(end):
			log.Error(err, "cannot verify that showback takes samples; starting anyway")
			return
		}
		time.Sleep(3 * time.Second)
	}
}

// validate checks the configuration before anything touches a cluster.
func validate(showbackURL string, dryRun bool, interval, poll time.Duration, concurrency int) error {
	switch {
	case showbackURL == "" && !dryRun:
		return fmt.Errorf("%s_SHOWBACK_URL is empty: showback URL is required", envVarPrefix)
	case interval < time.Minute || interval%time.Second != 0:
		return fmt.Errorf("interval %s: must be whole seconds, at least 1m", interval)
	case poll <= 0:
		return fmt.Errorf("poll %s: must be positive", poll)
	case concurrency < 1:
		return fmt.Errorf("concurrency %d: must be at least 1", concurrency)
	}
	return nil
}

func parseMetrics(s string) (map[string]bool, error) {
	set := map[string]bool{}
	for _, m := range strings.Split(s, ",") {
		m = strings.TrimSpace(m)
		if m == "" {
			continue
		}
		ok := false
		for _, known := range sandboxMetrics {
			ok = ok || m == known
		}
		if !ok {
			return nil, errors.New("unknown metric " + m)
		}
		set[m] = true
	}
	return set, nil
}

// newRegistry is the registry the process serves on /metrics: the Go and process collectors and the counter below.
//
// The counter is incremented ONCE PER LEASE ACQUISITION whose epoch could not be established (the Lease is not recorded as held by this process, or
// its creation time cannot be read): the process then samples and its usage records carry no epoch, so billing is not fenced for them. It is not a
// count of posts. A counter with no labels is exported as 0 from the first scrape, so `increase(...[15m]) > 0` fires on the first increment.
func newRegistry() (*prometheus.Registry, prometheus.Counter) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	noTenure := prometheus.NewCounter(prometheus.CounterOpts{Name: "cmp_usage_collector_lease_tenure_unestablished_total",
		Help: "Lease acquisitions by this process without an epoch to stamp on its usage records (billing is not fenced for them); once per acquisition, not per post."})
	reg.MustRegister(noTenure)
	return reg, noTenure
}

func metricsMux(reg *prometheus.Registry) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	return mux
}

func serve(addr string, reg *prometheus.Registry, log logr.Logger) {
	mux := metricsMux(reg)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		log.Error(err, "metrics server stopped")
	}
}
