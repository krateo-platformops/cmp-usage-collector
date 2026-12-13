// host-meter: the host-side meter and the blueprint image index writer of cmp-usage-collector.
//
//	host-meter meter         measure tenant pods on the host, attribute them by image digest,
//	                         post to showback as source=host-meter
//	host-meter index-writer  append approved blueprint images to the parent-side image index
//
// One binary, two Deployments with separate ServiceAccounts: the meter is read-only, the writer
// alone may write the index (docs/host-meter.md).
package main

import (
	"context"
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
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/hostmeter"
	"github.com/krateo-platformops/cmp-usage-collector/internal/indexwriter"
	"github.com/krateo-platformops/cmp-usage-collector/internal/projectedimages"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

const (
	serviceName  = "cmp-usage-collector"
	envVarPrefix = "CMP_USAGE_COLLECTOR"
)

// build is stamped at link time (-ldflags "-X main.build=...").
var build = "dev"

func e(name string) string { return envVarPrefix + "_" + name }

func main() {
	if len(os.Args) < 2 || (os.Args[1] != "meter" && os.Args[1] != "index-writer") {
		fmt.Fprintln(os.Stderr, "usage: host-meter meter|index-writer [flags]")
		os.Exit(2)
	}
	mode := os.Args[1]
	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	debug := fs.Bool("debug", env.Bool(e("DEBUG"), false), "Debug logging.")
	indexNS := fs.String("index-namespace", env.String(e("HOST_METER_INDEX_NAMESPACE"), blueprintindex.Namespace), "Namespace of the blueprint records and the image index.")
	metricsAddr := fs.String("metrics-addr", env.String(e("HOST_METER_METRICS_ADDR"), ":8080"), "Address of /metrics and /healthz.")
	rolloutNS := fs.String("rollout-namespace", env.String(e("HOST_METER_ROLLOUT_NAMESPACE"), "krateo-system"), "Namespace of the blueprint rollout ConfigMap.")
	rolloutName := fs.String("rollout-name", env.String(e("HOST_METER_ROLLOUT_NAME"), "blueprint-rollout"), "Name of the blueprint rollout ConfigMap (read-only: which blueprints each tenant holds; <name>.tested-digest).")
	// meter
	showbackURL := fs.String("showback-url", env.String(e("SHOWBACK_URL"), ""), "showback base URL (meter; required).")
	tokenFile := fs.String("showback-token-file", env.String(e("SHOWBACK_TOKEN_FILE"), "/var/run/secrets/showback/token"), "Projected ServiceAccount token (audience showback) sent to showback as a Bearer token, re-read on every request. Empty: send none.")
	org := fs.String("org", env.String(e("ORG"), "default"), "UsageRecord.org.")
	source := fs.String("source", env.String(e("HOST_METER_SOURCE"), hostmeter.DefaultSource), "UsageRecord.source.")
	interval := fs.Duration("interval", env.Duration(e("HOST_METER_INTERVAL"), 5*time.Minute), "Usage window.")
	tick := fs.Duration("tick", env.Duration(e("HOST_METER_TICK"), 30*time.Second), "Sampling period.")
	grace := fs.Duration("grace", env.Duration(e("HOST_METER_GRACE"), 30*time.Second), "How long after a window ends it is closed.")
	maxLate := fs.Duration("max-late", env.Duration(e("HOST_METER_MAX_LATE"), 10*time.Minute), "How long an unclosable window is retried before it is a counted gap.")
	metricSet := fs.String("metrics", env.String(e("HOST_METER_METRICS"), strings.Join(hostmeter.AllMetrics, ",")), "Emitted metrics, comma-separated; emit only metrics that have a price row.")
	platformBP := fs.String("platform-blueprint", env.String(e("HOST_METER_PLATFORM_BLUEPRINT"), "platform"), "Index entry whose digests are the child's platform components (metered as _platform).")
	dryRun := fs.Bool("dry-run", env.Bool(e("HOST_METER_DRY_RUN"), false), "Compute and log, post nothing.")
	httpTimeout := fs.Duration("http-timeout", env.Duration(e("HTTP_TIMEOUT"), 15*time.Second), "Timeout of each showback request.")
	// index-writer
	writerEvery := fs.Duration("writer-interval", env.Duration(e("INDEX_WRITER_INTERVAL"), 15*time.Second), "How often sandbox namespaces and the records are read (sandbox namespaces are short-lived).")
	cdSource := fs.Bool("composition-definitions", env.Bool(e("INDEX_WRITER_COMPOSITION_DEFINITIONS"), true), "Read status.chartImages of the CompositionDefinitions.")
	platformEnabled := fs.Bool("platform-source", env.Bool(e("INDEX_WRITER_PLATFORM_ENABLED"), false), "Feed the platform entry from a status field projected onto one object (no record needed). Needs the version, resource, namespace and name below.")
	platformGroup := fs.String("platform-source-group", env.String(e("INDEX_WRITER_PLATFORM_SOURCE_GROUP"), "composition.krateo.io"), "API group of the platform source object.")
	platformVersion := fs.String("platform-source-version", env.String(e("INDEX_WRITER_PLATFORM_SOURCE_VERSION"), ""), "API version of the platform source object (required with --platform-source; no default and no discovery).")
	platformResource := fs.String("platform-source-resource", env.String(e("INDEX_WRITER_PLATFORM_SOURCE_RESOURCE"), "installers"), "Resource (plural, lower case) of the platform source object.")
	platformNS := fs.String("platform-source-namespace", env.String(e("INDEX_WRITER_PLATFORM_SOURCE_NAMESPACE"), ""), "Namespace of the platform source object (required with --platform-source).")
	platformName := fs.String("platform-source-name", env.String(e("INDEX_WRITER_PLATFORM_SOURCE_NAME"), ""), "Name of the platform source object (required with --platform-source).")
	platformPath := fs.String("platform-source-status-path", env.String(e("INDEX_WRITER_PLATFORM_SOURCE_STATUS_PATH"), indexwriter.DefaultPlatformStatusPath), "Dotted path of {digests, pods, missingImageID} on the platform source object.")
	claimsEnabled := fs.Bool("tenant-claims", env.Bool(e("INDEX_WRITER_TENANT_CLAIMS_ENABLED"), false), "Record tenant-scoped image claims from the per-composition image breakdown projected on the parent (the child is never read).")
	claimsEvery := fs.Duration("tenant-claims-interval", env.Duration(e("INDEX_WRITER_TENANT_CLAIMS_INTERVAL"), time.Minute), "How often the parent projection is read for image claims.")
	claimsGroup := fs.String("projection-group", env.String(e("INDEX_WRITER_PROJECTION_GROUP"), projectedimages.DefaultGroup), "API group of the parent object that carries the projection.")
	claimsKind := fs.String("projection-kind", env.String(e("INDEX_WRITER_PROJECTION_KIND"), projectedimages.DefaultKind), "Kind of the parent object (one per tenant, in the tenant's host namespace) that carries the projection.")
	claimsField := fs.String("projection-images-field", env.String(e("INDEX_WRITER_PROJECTION_IMAGES_FIELD"), projectedimages.DefaultField), "Status field of that object listing, per composition, {id, kind, images}.")
	// meter: platform footprint check (an alert signal; it never changes what is billed)
	fpEnabled := fs.Bool("platform-footprint-enabled", env.Bool(e("HOST_METER_PLATFORM_FOOTPRINT_ENABLED"), false), "Flag a tenant whose _platform usage exceeds factor x the expected footprint.")
	fpCPU := fs.Float64("platform-footprint-cpu-cores", env.Float64(e("HOST_METER_PLATFORM_FOOTPRINT_CPU_CORES"), 0), "Expected _platform CPU of one tenant, in cores.")
	fpMem := fs.Float64("platform-footprint-memory-gib", env.Float64(e("HOST_METER_PLATFORM_FOOTPRINT_MEMORY_GIB"), 0), "Expected _platform memory of one tenant, in GiB.")
	fpFactor := fs.Float64("platform-footprint-factor", env.Float64(e("HOST_METER_PLATFORM_FOOTPRINT_FACTOR"), 1.5), "Multiple of the expected footprint above which a tenant is flagged.")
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

	// The platform source is checked before anything touches the cluster: a source that is enabled
	// without its full GVR and name is a configuration error, not a transient one.
	var platform *indexwriter.PlatformObject
	if mode == "index-writer" && *platformEnabled {
		platform = &indexwriter.PlatformObject{Group: *platformGroup, Version: *platformVersion, Resource: *platformResource,
			Namespace: *platformNS, Name: *platformName, StatusPath: *platformPath}
		if err := platform.Validate(); err != nil {
			fail(err, "invalid platform source configuration")
		}
	}

	cfg, err := ctrl.GetConfig()
	if err != nil {
		fail(err, "cannot get API server config")
	}
	kc, err := client.New(cfg, client.Options{})
	if err != nil {
		fail(err, "cannot create client")
	}
	// The kubelets are read directly (nodes/stats), with the pod's own ServiceAccount token and the
	// cluster CA from the same rest config: the kubelet's serving certificate is verified, never skipped.
	kubeletHTTP, err := rest.HTTPClientFor(cfg)
	if err != nil {
		fail(err, "cannot create the kubelet HTTP client")
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	go serve(*metricsAddr, reg, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	switch mode {
	case "meter":
		if *showbackURL == "" && !*dryRun {
			fail(fmt.Errorf("%s_SHOWBACK_URL is empty", envVarPrefix), "showback URL is required")
		}
		if *interval < time.Minute || *interval%time.Second != 0 || *tick <= 0 || *grace < 0 {
			fail(fmt.Errorf("interval %s tick %s", *interval, *tick), "interval must be whole seconds, at least 1m; tick positive")
		}
		if *fpEnabled && (*fpCPU <= 0 || *fpMem <= 0 || *fpFactor <= 0) {
			fail(fmt.Errorf("cpu %v memory %v factor %v", *fpCPU, *fpMem, *fpFactor), "platform footprint needs positive cpuCores, memoryGiB and factor")
		}
		set := map[string]bool{}
		for _, m := range strings.Split(*metricSet, ",") {
			m = strings.TrimSpace(m)
			if m == "" {
				continue
			}
			ok := false
			for _, known := range hostmeter.AllMetrics {
				ok = ok || m == known
			}
			if !ok {
				fail(fmt.Errorf("metric %q", m), "unknown metric")
			}
			set[m] = true
		}
		r := &hostmeter.Runner{
			Cfg: hostmeter.Config{Org: *org, Source: *source, Interval: *interval, Grace: *grace, MaxLate: *maxLate,
				Metrics: set, PlatformBlueprint: *platformBP, DryRun: *dryRun,
				Footprint: hostmeter.Footprint{Enabled: *fpEnabled, CPUCores: *fpCPU, MemoryGiB: *fpMem, Factor: *fpFactor}},
			Cluster: &hostmeter.Kube{Reader: kc, HTTP: kubeletHTTP, IndexNamespace: *indexNS, RolloutNamespace: *rolloutNS, RolloutName: *rolloutName},
			Sink:    newShowbackClient(*showbackURL, *tokenFile, *httpTimeout),
			Log:     log.WithName("host-meter"),
			Metrics: hostmeter.NewMetrics(reg),
		}
		log.Info("starting", "mode", mode, "version", build, "showback", *showbackURL, "org", *org, "interval", interval.String(), "metrics", *metricSet, "dryRun", *dryRun)
		_ = r.Start(ctx, *tick)
	case "index-writer":
		w := &indexwriter.Writer{Client: kc, Namespace: *indexNS,
			RolloutNamespace: *rolloutNS, RolloutName: *rolloutName,
			Log: log.WithName("index-writer"), Metrics: indexwriter.NewMetrics(reg)}
		if platform != nil {
			dc, err := dynamic.NewForConfig(cfg)
			if err != nil {
				fail(err, "cannot create the dynamic client")
			}
			platform.Client = dc
			w.Platform = platform
			w.PlatformBlueprint = *platformBP
		}
		if *cdSource {
			w.Charts = &indexwriter.CompositionDefinitions{Reader: kc}
		}
		if *claimsEnabled {
			tw := &indexwriter.TenantClaimsWriter{Client: kc, Namespace: *indexNS, PlatformBlueprint: *platformBP,
				RolloutNamespace: *rolloutNS, RolloutName: *rolloutName,
				Images: &projectedimages.Reader{Parent: kc, Group: *claimsGroup, Kind: *claimsKind, Field: *claimsField, Served: servedVersions(cfg)},
				Log:    log.WithName("tenant-claims"), Metrics: w.Metrics}
			go func() {
				ct := time.NewTicker(*claimsEvery)
				defer ct.Stop()
				for {
					if err := tw.Reconcile(ctx); err != nil {
						log.Error(err, "tenant claims reconcile failed")
					}
					select {
					case <-ctx.Done():
						return
					case <-ct.C:
					}
				}
			}()
		}
		log.Info("starting", "mode", mode, "version", build, "namespace", *indexNS, "interval", writerEvery.String(), "tenantClaims", *claimsEnabled)
		t := time.NewTicker(*writerEvery)
		defer t.Stop()
		for {
			if err := w.Reconcile(ctx); err != nil {
				log.Error(err, "index reconcile failed")
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}
}

// newShowbackClient is the one place the meter's showback client is built, so its HTTP client
// is wired like the collector's.
func newShowbackClient(url, tokenFile string, timeout time.Duration) *showback.Client {
	return &showback.Client{BaseURL: url, TokenFile: tokenFile, HTTP: &http.Client{Timeout: timeout}}
}

func serve(addr string, reg *prometheus.Registry, log logr.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		log.Error(err, "metrics server stopped")
	}
}

// servedVersions returns the served versions of an API group of the parent (discovery).
func servedVersions(cfg *rest.Config) func(ctx context.Context, group string) ([]string, error) {
	return func(_ context.Context, group string) ([]string, error) {
		dc, err := discovery.NewDiscoveryClientForConfig(cfg)
		if err != nil {
			return nil, err
		}
		groups, err := dc.ServerGroups()
		if err != nil {
			return nil, err
		}
		var out []string
		for _, g := range groups.Groups {
			if g.Name == group {
				for _, v := range g.Versions {
					out = append(out, v.Version)
				}
			}
		}
		return out, nil
	}
}
