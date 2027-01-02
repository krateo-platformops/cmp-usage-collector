// cmp-usage-collector: the CMP's parent-side usage collector. It reads each tenant child's
// OpenStack usage from the parent cluster and writes it to showback, stamped with the tenant
// the parent knows (docs/design.md).
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/provider-runtime/pkg/logging"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/krateo-platformops/cmp-usage-collector/internal/capwait"
	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/health"
	"github.com/krateo-platformops/cmp-usage-collector/internal/integrity"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
	"github.com/krateo-platformops/cmp-usage-collector/internal/tags"
)

const (
	serviceName  = "cmp-usage-collector"
	envVarPrefix = "CMP_USAGE_COLLECTOR"
	leaseName    = "leader-election-cmp-usage-collector"
)

// build is stamped at link time (-ldflags "-X main.build=...").
var build = "dev"

func e(name string) string { return envVarPrefix + "_" + name }

func main() {
	debug := flag.Bool("debug", env.Bool(e("DEBUG"), false), "Debug logging.")
	leaderElection := flag.Bool("leader-election", env.Bool(e("LEADER_ELECTION"), false), "Use leader election (only the leader collects).")
	showbackURL := flag.String("showback-url", env.String(e("SHOWBACK_URL"), ""), "showback base URL, e.g. http://showback.krateo-system.svc:8080 (required).")
	showbackTokenFile := flag.String("showback-token-file", env.String(e("SHOWBACK_TOKEN_FILE"), "/var/run/secrets/showback/token"), "Projected ServiceAccount token (audience showback) sent to showback as a Bearer token, re-read on every request. Empty: send none (a showback with auth.mode=off only).")
	org := flag.String("org", env.String(e("ORG"), "default"), "UsageRecord.org stamped on every record.")
	blueprint := flag.String("blueprint", env.String(e("BLUEPRINT"), "openstack"), "UsageRecord.blueprint and health_records.blueprint: the blueprint name the usage is attributed to (not a price key).")
	source := flag.String("source", env.String(e("SOURCE"), serviceName), "UsageRecord.source.")
	interval := flag.Duration("interval", env.Duration(e("INTERVAL"), 5*time.Minute), "Usage window; must equal the OpenStack chart's serviceContract.usage.interval the price list is built on.")
	tick := flag.Duration("tick", env.Duration(e("TICK"), 30*time.Second), "How often the current window is attempted for installs that have not completed it.")
	fillMaxAge := flag.Duration("fill-max-age", env.Duration(e("FILL_MAX_AGE"), 7*24*time.Hour), "How far back windows without figures are filled from what OpenStack still knows (0: never).")
	deletedKept := flag.Duration("deleted-servers-kept", env.Duration(e("DELETED_SERVERS_KEPT"), 0), "How long the OpenStack installations keep deleted servers before they purge them (0: forever).")
	concurrency := flag.Int("concurrency", env.Int(e("CONCURRENCY"), collector.DefaultConcurrency), "How many installs are asked at once; those that do not answer have as many slots of their own.")
	perChild := flag.Duration("per-child-timeout", env.Duration(e("PER_CHILD_TIMEOUT"), 90*time.Second), "Upper bound for one install's collection.")
	httpTimeout := flag.Duration("http-timeout", env.Duration(e("HTTP_TIMEOUT"), 15*time.Second), "Timeout of each OpenStack, child API or showback request.")
	capacity := flag.String("capacity", env.String(e("CAPACITY"), collector.CapacityTenant), "Capacity rows: tenant (stamped with the child's tenant) or off.")
	keystoneSvc := flag.String("keystone-service", env.String(e("KEYSTONE_SERVICE"), "keystone-api"), "Child Service marking an OpenStack installation.")
	openrc := flag.String("openrc-secret", env.String(e("OPENRC_SECRET"), "keystone-keystone-admin"), "Admin openrc Secret in the installation's child namespace; read only to bootstrap or rotate the reader.")
	kcPrefix := flag.String("kubeconfig-secret-prefix", env.String(e("KUBECONFIG_SECRET_PREFIX"), "vc-"), "Prefix of the vcluster kubeconfig Secret in the host namespace.")
	kcKey := flag.String("kubeconfig-secret-key", env.String(e("KUBECONFIG_SECRET_KEY"), "config"), "Key of the kubeconfig in that Secret.")
	childDomain := flag.String("child-cluster-domain", env.String(e("CHILD_CLUSTER_DOMAIN"), "cluster.local"), "Cluster domain inside the children.")
	hostDomain := flag.String("host-cluster-domain", env.String(e("HOST_CLUSTER_DOMAIN"), "cluster.local"), "Cluster domain of the parent.")
	iface := flag.String("openstack-interface", env.String(e("OPENSTACK_INTERFACE"), "internal"), "Catalog interface to use: internal, public or admin.")
	readerUser := flag.String("reader-username", env.String(e("READER_USERNAME"), "krateo-usage-reader"), "Keystone user the collector bootstraps in every installation (role reader).")
	readerDomain := flag.String("reader-domain-id", env.String(e("READER_DOMAIN_ID"), "default"), "Domain id the reader user lives in.")
	readerRole := flag.String("reader-role", env.String(e("READER_ROLE"), "reader"), "Keystone role granted to the reader, inherited to every project of every domain.")
	readerStoreNS := flag.String("reader-store-namespace", env.String(e("READER_STORE_NAMESPACE"), ""), "Parent namespace, holding nothing else, where the collector keeps every installation's reader credential (required).")
	rotation := flag.Duration("reader-rotation-period", env.Duration(e("READER_ROTATION_PERIOD"), 24*time.Hour), "Rotate the reader's password when older (0 = only when missing or invalid). Each rotation also grants the reader on domains created since.")
	integ := flag.Bool("integrity", env.Bool(e("INTEGRITY"), true), "Cross-check reported usage against the host-side resource use of each child.")
	computeSel := flag.String("integrity-compute-selectors", env.String(e("INTEGRITY_COMPUTE_SELECTORS"), "application=nova,component=compute;application=libvirt"), "Label selectors (';'-separated, any matches) of a child's compute pods on the host.")
	storageSel := flag.String("integrity-storage-selector", env.String(e("INTEGRITY_STORAGE_SELECTOR"), ""), "Label selector of the PVCs backing a child's block storage (empty disables the storage check).")
	busy := flag.Float64("integrity-busy-cores", env.Float64(e("INTEGRITY_BUSY_CORES"), 1.0), "instances_zero_compute_busy: host CPU cores at or above which 0 reported instances is implausible.")
	cpuRatio := flag.Float64("integrity-cpu-ratio", env.Float64(e("INTEGRITY_CPU_RATIO"), 1.5), "vcpu_underreported: allowed host CPU per reported vCPU.")
	cpuSlack := flag.Float64("integrity-cpu-slack-cores", env.Float64(e("INTEGRITY_CPU_SLACK_CORES"), 1.0), "vcpu_underreported: allowed host CPU on top (agents, overhead).")
	memRatio := flag.Float64("integrity-mem-ratio", env.Float64(e("INTEGRITY_MEM_RATIO"), 1.5), "ram_underreported: allowed host memory per reported MiB.")
	memSlack := flag.Float64("integrity-mem-slack-mib", env.Float64(e("INTEGRITY_MEM_SLACK_MIB"), 2048), "ram_underreported: allowed host memory on top, MiB.")
	storTol := flag.Float64("integrity-storage-tolerance", env.Float64(e("INTEGRITY_STORAGE_TOLERANCE"), 0.1), "storage_exceeds_backing: allowed excess of storage.used over backing PVC capacity.")
	consec := flag.Int("integrity-consecutive-windows", env.Int(e("INTEGRITY_CONSECUTIVE_WINDOWS"), 3), "Consecutive implausible windows before a check is flagged.")
	instKind := flag.String("instance-resource", env.String(e("INSTANCE_RESOURCE"), "openstacks.composition.krateo.io"), "Kind of the blueprint instance an installation belongs to, as <plural>.<group>, in the installation's child namespace. Its UID is the composition_id of the records.")
	rrOn := flag.Bool("resource-records", env.Bool(e("RESOURCE_RECORDS"), false), "One usage record per server, volume, snapshot and floating IP, with its own tags; the project's record carries the rest of the total.")
	rrMax := flag.Int("resource-records-max", env.Int(e("RESOURCE_RECORDS_MAX"), 300), "Most resources of one tenant with records of their own; what does not fit stays in the project's total.")
	rrKeys := flag.String("metadata-tag-keys", env.String(e("METADATA_TAG_KEYS"), ""), "Metadata keys of servers, volumes and snapshots that are tags, comma-separated. Nothing else is taken from metadata.")
	rrPublished := flag.String("published-tag-keys", env.String(e("PUBLISHED_TAG_KEYS"), ""), "ConfigMap key with more such keys, as <namespace>/<name>/<key>. Empty: none.")
	samplesOn := flag.Bool("samples", env.Bool(e("SAMPLES"), false), "Also post one-minute utilization samples of each OpenStack installation (POST /v1/samples), a monitoring series showback never rates; the billing window is unchanged. Needs a showback that announces usageSamples.")
	samplesConc := flag.Int("samples-concurrency", env.Int(e("SAMPLES_CONCURRENCY"), 4), "Installations read at once by the sample loop.")
	healthOn := flag.Bool("health", env.Bool(e("HEALTH"), false), "Emit the service contract's health rows (ClickHouse health_records).")
	healthInterval := flag.Duration("health-interval", env.Duration(e("HEALTH_INTERVAL"), time.Minute), "Health window: the OpenStack chart's serviceContract.health.interval.")
	healthTick := flag.Duration("health-tick", env.Duration(e("HEALTH_TICK"), 15*time.Second), "How often a health window not yet written is attempted.")
	healthPerChild := flag.Duration("health-per-child-timeout", env.Duration(e("HEALTH_PER_CHILD_TIMEOUT"), 30*time.Second), "Upper bound for one install's health evaluation.")
	healthProbe := flag.Duration("health-probe-timeout", env.Duration(e("HEALTH_PROBE_TIMEOUT"), 5*time.Second), "Per-operation timeout of each endpoint probe (the emitter's 5s).")
	healthConc := flag.Int("health-concurrency", env.Int(e("HEALTH_CONCURRENCY"), 8), "Installs evaluated at once.")
	healthExpected := flag.String("health-expected", env.String(e("HEALTH_EXPECTED"), defaultExpected), "Expected components: type[|type]=<child marker Service>, comma-separated (no marker: always expected).")
	chURL := flag.String("health-clickhouse-url", env.String(e("HEALTH_CLICKHOUSE_URL"), "http://krateo-clickstack-clickhouse-clickhouse-headless.krateo-system.svc:8123"), "ClickHouse HTTP interface.")
	chDB := flag.String("health-clickhouse-database", env.String(e("HEALTH_CLICKHOUSE_DATABASE"), "default"), "Database of the health table.")
	chTable := flag.String("health-clickhouse-table", env.String(e("HEALTH_CLICKHOUSE_TABLE"), "health_records"), "Health table.")
	chCAFile := flag.String("health-clickhouse-ca-file", env.String(e("HEALTH_CLICKHOUSE_CA_FILE"), ""), "A PEM file with a CA to trust in addition to the system roots for an https ClickHouse URL, read again for every new connection. Empty: the system roots only.")
	chServerName := flag.String("health-clickhouse-server-name", env.String(e("HEALTH_CLICKHOUSE_SERVER_NAME"), ""), "The name the ClickHouse server certificate must carry when it is not the host of the URL. Empty: the host of the URL.")
	chBootstrap := flag.Bool("health-clickhouse-bootstrap", env.Bool(e("HEALTH_CLICKHOUSE_BOOTSTRAP"), true), "Create the health table when missing (the emitter's bootstrapHealthTable).")
	flag.Parse()

	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	lh := logging.NewOTelHandler(level, os.Stderr, serviceName)
	log := logr.FromSlogHandler(slog.New(lh).Handler())
	ctrl.SetLogger(log)

	fail := func(err error, msg string) {
		log.Error(err, msg)
		os.Exit(1)
	}
	if *showbackURL == "" {
		fail(fmt.Errorf("%s_SHOWBACK_URL is empty", envVarPrefix), "showback URL is required")
	}
	if *capacity != collector.CapacityTenant && *capacity != collector.CapacityOff {
		fail(fmt.Errorf("capacity %q", *capacity), "capacity must be tenant or off")
	}
	if *interval < time.Minute || *interval%time.Second != 0 {
		fail(fmt.Errorf("interval %s", *interval), "interval must be whole seconds and at least 1m")
	}
	// A ticker refuses a period of zero or less (it panics), and a zero timeout ends every collection before it starts.
	if *tick <= 0 || *perChild <= 0 {
		fail(fmt.Errorf("tick %s per-child-timeout %s", *tick, *perChild), "tick and per-child-timeout must be positive")
	}
	if *concurrency < 1 || *concurrency > 64 {
		fail(fmt.Errorf("concurrency %d", *concurrency), "concurrency must be 1 to 64")
	}
	if *deletedKept < 0 {
		fail(fmt.Errorf("deleted-servers-kept %s", *deletedKept), "deleted-servers-kept must not be negative")
	}
	if *fillMaxAge < 0 || *fillMaxAge > 31*24*time.Hour {
		fail(fmt.Errorf("fill-max-age %s", *fillMaxAge), "fill-max-age must be 0 to 744h")
	}
	if *readerStoreNS == "" {
		fail(fmt.Errorf("%s_READER_STORE_NAMESPACE is empty", envVarPrefix), "the reader credential store namespace is required")
	}

	instRes := schema.ParseGroupResource(*instKind)
	if instRes.Group == "" || instRes.Resource == "" {
		fail(fmt.Errorf("%q", *instKind), "instance-resource must be <plural>.<group>")
	}
	rr, err := resourceRecords(*rrOn, *rrMax, *rrKeys, *rrPublished)
	if err != nil {
		fail(err, "resource records")
	}

	var integCfg *integrity.Config
	if *integ {
		ic := integrity.Config{BusyCores: *busy, CPURatio: *cpuRatio, CPUSlackCores: *cpuSlack, MemRatio: *memRatio,
			MemSlackMiB: *memSlack, StorageTolerance: *storTol, ConsecutiveWindows: *consec}
		for _, raw := range strings.Split(*computeSel, ";") {
			if strings.TrimSpace(raw) == "" {
				continue
			}
			sel, err := labels.Parse(raw)
			if err != nil {
				fail(err, "integrity compute selector")
			}
			ic.ComputeSelectors = append(ic.ComputeSelectors, sel)
		}
		if strings.TrimSpace(*storageSel) != "" {
			sel, err := labels.Parse(*storageSel)
			if err != nil {
				fail(err, "integrity storage selector")
			}
			ic.StorageSelector = sel
		}
		if ic.ConsecutiveWindows < 1 || ic.CPURatio < 1 || ic.MemRatio < 1 || ic.BusyCores <= 0 || ic.CPUSlackCores < 0 || ic.MemSlackMiB < 0 || ic.StorageTolerance < 0 {
			fail(fmt.Errorf("%+v", ic), "integrity thresholds: ratios >= 1, busy cores > 0, slacks/tolerance >= 0, consecutive windows >= 1")
		}
		integCfg = &ic
	}

	var healthCfg *collector.HealthConfig
	var healthSink *health.Writer
	if *healthOn {
		// The ClickHouse credential comes from the environment only (a Secret reference in the
		// chart), never from a flag a process listing would show.
		chUser, chPass := os.Getenv(e("HEALTH_CLICKHOUSE_USERNAME")), os.Getenv(e("HEALTH_CLICKHOUSE_PASSWORD"))
		exp, err := health.ParseExpected(*healthExpected)
		switch {
		case err != nil:
			fail(err, "health expected components")
		case chUser == "" || chUser == "default":
			fail(fmt.Errorf("%s_HEALTH_CLICKHOUSE_USERNAME is %q", envVarPrefix, chUser), "health needs the collector's OWN ClickHouse user, never the default one")
		case *chURL == "":
			fail(errors.New("empty"), "health ClickHouse URL is required")
		case !health.ValidIdent(*chDB) || !health.ValidIdent(*chTable):
			fail(fmt.Errorf("%q.%q", *chDB, *chTable), "health database and table must be plain identifiers")
		case *healthInterval < 10*time.Second || *healthInterval%time.Second != 0 || *healthTick <= 0 || *healthPerChild <= 0 || *healthProbe <= 0 || *healthConc < 1:
			fail(fmt.Errorf("interval %s tick %s", *healthInterval, *healthTick), "health interval must be whole seconds and at least 10s; tick, timeouts and concurrency positive")
		}
		healthCfg = &collector.HealthConfig{Interval: *healthInterval, Tick: *healthTick, PerChildTimeout: *healthPerChild,
			ProbeTimeout: *healthProbe, Concurrency: *healthConc, Expected: exp}
		chHTTP := &http.Client{Timeout: *httpTimeout}
		// Only when a CA file or server name is given the ClickHouse client gets a transport of its own (never
		// http.DefaultTransport); otherwise it keeps the default one and nothing changes.
		tr, terr := health.NewTransport(health.TLSOptions{URL: *chURL, CAFile: *chCAFile, ServerName: *chServerName, Log: log.WithName("clickhouse-tls")})
		if terr != nil {
			fail(terr, fmt.Sprintf("health ClickHouse TLS (%s_HEALTH_CLICKHOUSE_CA_FILE, %s_HEALTH_CLICKHOUSE_SERVER_NAME)", envVarPrefix, envVarPrefix))
		}
		if tr != nil {
			chHTTP.Transport = tr
		}
		healthSink = &health.Writer{URL: *chURL, Username: chUser, Password: chPass, Database: *chDB, Table: *chTable,
			Bootstrap: *chBootstrap, HTTP: chHTTP}
	}

	cfg, err := ctrl.GetConfig()
	if err != nil {
		fail(err, "cannot get API server config")
	}
	tenantSel := labels.SelectorFromSet(labels.Set{discovery.TenantLabel: "true"})
	managedSel, err := labels.Parse(discovery.ManagedByLabel)
	if err != nil {
		fail(err, "selector")
	}

	col := &collector.Collector{
		Cfg: collector.Config{
			Org: *org, Blueprint: *blueprint, Source: *source, Interval: *interval, Tick: *tick,
			PerChildTimeout: *perChild, Concurrency: *concurrency, FillMaxAge: *fillMaxAge, DeletedServersKept: *deletedKept, Capacity: *capacity, OpenStackInterface: *iface,
			Discovery: discovery.Options{KeystoneService: *keystoneSvc, ChildClusterDomain: *childDomain, HostClusterDomain: *hostDomain},
			Reader: collector.ReaderConfig{Username: *readerUser, DomainID: *readerDomain, Role: *readerRole,
				OpenRCSecret: *openrc, RotationPeriod: *rotation},
			Integrity: integCfg, IntegrityServiceName: serviceName,
			Health:   healthCfg, // nil when health is off
			Instance: instRes, ResourceRecords: rr,
		},
		Sink:    &showback.Client{BaseURL: *showbackURL, TokenFile: *showbackTokenFile, HTTP: &http.Client{Timeout: *httpTimeout}},
		HTTP:    &http.Client{Timeout: *httpTimeout, CheckRedirect: noRedirects},
		Log:     log.WithName("collector"),
		Metrics: collector.NewMetrics(crmetrics.Registry),
	}

	if *samplesOn {
		if *samplesConc < 1 {
			fail(fmt.Errorf("samples-concurrency %d", *samplesConc), "samples-concurrency must be at least 1")
		}
		col.Cfg.Samples = &collector.SamplesConfig{Interval: time.Minute, Concurrency: *samplesConc}
		// A showback that does not (yet) take samples would refuse every post. The sample loop and the pod's readiness wait for it (see
		// SamplesGate, added to the manager below) instead of the process exiting; the billing window never waits.
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		LeaderElection:   *leaderElection,
		LeaderElectionID: leaseName,
		// The process exits right after the manager stops, so releasing the lease on the way out
		// is safe, and a replacement pod takes over at once instead of after the lease expires.
		LeaderElectionReleaseOnCancel: true,
		HealthProbeBindAddress:        ":8081",
		LeaderElectionNamespace:       os.Getenv("POD_NAMESPACE"),
		// Only what discovery reads is cached, and only the labelled part of it: tenant
		// namespaces and vcluster-synced Services. Secrets are never cached (no list/watch):
		// they are read with the uncached APIReader, one named Get at a time.
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Namespace{}: {Label: tenantSel},
				&corev1.Service{}:   {Label: managedSel},
			},
		},
		Client: client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
		Metrics: metricsserver.Options{
			BindAddress:   ":8080",
			ExtraHandlers: map[string]http.Handler{"/status": col.StatusHandler()},
		},
	})
	if err != nil {
		fail(err, "cannot create manager")
	}
	col.Cache = mgr.GetClient()
	col.Child = &child.KubeconfigOpener{
		Parent: mgr.GetAPIReader(), KubeconfigSecretPrefix: *kcPrefix, KubeconfigKey: *kcKey, Timeout: *httpTimeout,
	}
	// The reader credentials, in the parent: uncached named reads, writes straight to the API.
	secrets := &store.SecretStore{Reader: mgr.GetAPIReader(), Writer: mgr.GetClient(), Namespace: *readerStoreNS}
	col.Readers, col.Windows = secrets, secrets
	if *leaderElection {
		host, err := os.Hostname() // the name the manager signs the Lease with
		if err != nil {
			fail(err, "hostname")
		}
		col.Turn = collector.LeaseTurn(mgr.GetAPIReader(), os.Getenv("POD_NAMESPACE"), leaseName, host)
	}
	// Pods, PVCs and pod metrics of one tenant namespace, read once per window: uncached.
	col.Host = mgr.GetAPIReader()
	if err := mgr.Add(col); err != nil {
		fail(err, "cannot add collector")
	}
	var samplesGate *collector.SamplesGate
	if col.Cfg.Samples != nil {
		sink := col.Sink
		samplesGate = &collector.SamplesGate{
			Waiter: capwait.Waiter{Name: "usageSamples", Check: sink.CheckUsageSamples,
				Definite:   func(err error) bool { var b *showback.SamplesBelowFloorError; return errors.As(err, &b) },
				UnknownFor: 30 * time.Second, Log: log.WithName("samples")},
			Gauge: capwait.NewGauge(crmetrics.Registry, "usageSamples").WithLabelValues("usageSamples"),
		}
		loop := col.SamplesRunnable()
		loop.Gate = samplesGate
		if err := mgr.Add(samplesGate); err != nil {
			fail(err, "cannot add the samples gate")
		}
		if err := mgr.Add(loop); err != nil {
			fail(err, "cannot add sample loop")
		}
	}
	if healthCfg != nil {
		col.HealthSink = healthSink
		if err := mgr.Add(col.HealthRunnable()); err != nil {
			fail(err, "cannot add health loop")
		}
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		fail(err, "healthz")
	}
	readyz := healthz.Checker(healthz.Ping)
	if samplesGate != nil {
		readyz = samplesGate.Ready
	}
	if err := mgr.AddReadyzCheck("readyz", readyz); err != nil {
		fail(err, "readyz")
	}
	log.Info("starting", "version", build, "showback", *showbackURL, "org", *org, "blueprint", *blueprint, "interval", interval.String(), "capacity", *capacity,
		"health", *healthOn, "healthTable", *chDB+"."+*chTable)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		fail(err, "manager stopped")
	}
}

// resourceRecords checks the settings of the records per resource.
func resourceRecords(on bool, most int, keys, published string) (collector.ResourceRecordsConfig, error) {
	rr := collector.ResourceRecordsConfig{Enabled: on, MaxPerTenant: most}
	if most < 1 || most > 5000 {
		return rr, fmt.Errorf("the maximum per tenant is %d, not 1 to 5000", most)
	}
	for i, k := range strings.Split(keys, ",") {
		if k = strings.TrimSpace(k); k == "" {
			continue
		}
		if !tags.ValidKey(k) || tags.Reserved[k] {
			return rr, fmt.Errorf("metadata tag key number %d is not a tag key, or is reserved", i+1)
		}
		rr.MetadataKeys = append(rr.MetadataKeys, k)
	}
	if published != "" {
		p := strings.Split(published, "/")
		if len(p) != 3 || p[0] == "" || p[1] == "" || p[2] == "" {
			return rr, fmt.Errorf("published tag keys %q is not <namespace>/<name>/<key>", published)
		}
		rr.Published = &collector.PublishedKeys{Namespace: p[0], Name: p[1], Key: p[2]}
	}
	return rr, nil
}

// defaultExpected: the OpenStack-Helm services the blueprint deploys, by the child Service that
// marks each one installed (docs/design.md, "Health").
const defaultExpected = "identity=keystone-api,image=glance-api,compute=nova-api,placement=placement-api," +
	"network=neutron-server,volumev3|block-storage=cinder-api,orchestration=heat-api"

// OpenStack endpoints are tenant-administered: a redirect could point anywhere, so none is
// followed (every URL the collector connects to goes through the child's Mapper).
func noRedirects(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
