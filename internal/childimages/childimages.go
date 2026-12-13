// Package childimages reads, from a tenant child, the images its compositions report running.
//
// The read goes through a READ-ONLY child ServiceAccount, never the vcluster admin kubeconfig
// (package child): a ServiceAccount allowed only get and list on compositions and their status
// (group composition.krateo.io). Its token reaches the parent as a Secret in the tenant's host
// namespace (a kubeconfig under key config, exported by the vcluster), with no human in the
// path. The kubeconfig is accepted only if it holds one cluster, user and context, a bearer token
// and an inline CA, and names a Service of the tenant's own namespace; exec and auth-provider
// plugins, client certificates, file references and other servers are refused. The collector
// reads the Secret per pass, keeps the token in memory only, and never writes it to disk or logs
// it.
//
// What a composition reports is written by the child and the tenant is administrator there, so
// everything returned here is a CLAIM: the caller decides what, if anything, it proves.
package childimages

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"net"
	"net/url"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"

	disc "github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

// Defaults of the contract with the platform that seeds the reader.
const (
	DefaultSecretName = "composition-images-reader"
	DefaultGroup      = "composition.krateo.io"
	DefaultField      = "runningImages"

	keyConfig = "config"

	pageSize = 500
)

// Failure reasons.
var (
	ErrReaderMissing   = errors.New("child reader Secret missing")
	ErrReaderRefused   = errors.New("child reader kubeconfig refused")
	ErrChildUnreadable = errors.New("child API unreadable")
)

// Composition is one composition as the child reports it.
type Composition struct {
	Kind string
	UID  string
	// HasField is false when status carries no images field at all: "no information", never an
	// empty set.
	HasField bool
	// ImageIDs are the raw kubelet imageID strings of the field (a sorted, deduplicated list of strings).
	ImageIDs []string
	// Stale is true when status.unrefreshedFields names the field: the value is a leftover.
	Stale bool
}

// Reader reads compositions of a child through its read-only reader ServiceAccount.
type Reader struct {
	// Parent must be an uncached reader.
	Parent client.Reader
	// SecretName is the reader Secret in the tenant's host namespace.
	SecretName string
	// Group of the composition CRDs and Field of status that holds the images.
	Group, Field string
	Timeout      time.Duration
	// HostOverride replaces the API server address (tests only).
	HostOverride func(ch disc.Child) (host, serverName string)
}

func (r *Reader) secretName() string {
	if r.SecretName != "" {
		return r.SecretName
	}
	return DefaultSecretName
}

func (r *Reader) group() string {
	if r.Group != "" {
		return r.Group
	}
	return DefaultGroup
}

func (r *Reader) field() string {
	if r.Field != "" {
		return r.Field
	}
	return DefaultField
}

func (r *Reader) config(ctx context.Context, ch disc.Child) (*rest.Config, error) {
	var sec corev1.Secret
	name := r.secretName()
	if err := r.Parent.Get(ctx, types.NamespacedName{Namespace: ch.HostNamespace, Name: name}, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w: %s/%s", ErrReaderMissing, ch.HostNamespace, name)
		}
		return nil, fmt.Errorf("%w: read %s/%s: %v", ErrReaderMissing, ch.HostNamespace, name, err)
	}
	raw := sec.Data[keyConfig]
	defer clear(sec.Data)
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: %s/%s has no key %q", ErrReaderMissing, ch.HostNamespace, name, keyConfig)
	}
	cfg, serverName, err := parseReaderKubeconfig(raw, ch.HostNamespace)
	clear(raw)
	if err != nil {
		// The reason names the rule that failed, never any content of the kubeconfig.
		return nil, fmt.Errorf("%w: %s/%s: %v", ErrReaderRefused, ch.HostNamespace, name, err)
	}
	if r.HostOverride != nil {
		cfg.Host, serverName = r.HostOverride(ch)
	}
	cfg.TLSClientConfig.ServerName = serverName
	cfg.Timeout = r.Timeout
	cfg.UserAgent = "cmp-usage-collector"
	return cfg, nil
}

// parseReaderKubeconfig accepts exactly one cluster, user and context, a bearer token and the CA
// as inline data, and a server inside the tenant's own host namespace (https://<svc>.<ns>.svc).
// Anything that could make the collector run a program, read a file, skip verification, use a
// proxy or reach another host is refused. The error never contains kubeconfig content.
func parseReaderKubeconfig(raw []byte, hostNamespace string) (*rest.Config, string, error) {
	kc, err := clientcmd.Load(raw)
	if err != nil {
		return nil, "", errors.New("unparseable kubeconfig")
	}
	if len(kc.Clusters) != 1 || len(kc.AuthInfos) != 1 || len(kc.Contexts) != 1 {
		return nil, "", errors.New("kubeconfig must hold exactly one cluster, user and context")
	}
	var cl *clientcmdapi.Cluster
	var au *clientcmdapi.AuthInfo
	var cx *clientcmdapi.Context
	for _, v := range kc.Clusters {
		cl = v
	}
	for _, v := range kc.AuthInfos {
		au = v
	}
	for _, v := range kc.Contexts {
		cx = v
	}
	if kc.Clusters[cx.Cluster] == nil || kc.AuthInfos[cx.AuthInfo] == nil {
		return nil, "", errors.New("context does not name the cluster and user")
	}
	switch {
	case au.Exec != nil, au.AuthProvider != nil:
		return nil, "", errors.New("exec and auth-provider plugins are refused")
	case au.ClientCertificate != "" || au.ClientKey != "" || len(au.ClientCertificateData) > 0 || len(au.ClientKeyData) > 0:
		return nil, "", errors.New("client certificates are refused: token only")
	case au.TokenFile != "" || au.Username != "" || au.Password != "" || au.Impersonate != "" || len(au.ImpersonateGroups) > 0:
		return nil, "", errors.New("only a bearer token is accepted")
	case strings.TrimSpace(au.Token) == "":
		return nil, "", errors.New("no bearer token")
	case cl.CertificateAuthority != "" || len(cl.CertificateAuthorityData) == 0:
		return nil, "", errors.New("the CA must be inline data")
	case cl.InsecureSkipTLSVerify || cl.ProxyURL != "" || cl.TLSServerName != "":
		return nil, "", errors.New("insecure, proxy and server-name settings are refused")
	}
	u, err := url.Parse(cl.Server)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" {
		return nil, "", errors.New("server must be an https URL")
	}
	host := u.Hostname()
	suffix := "." + hostNamespace + ".svc"
	if net.ParseIP(host) != nil || !strings.HasSuffix(host, suffix) || len(host) == len(suffix) || strings.Contains(strings.TrimSuffix(host, suffix), ".") {
		return nil, "", fmt.Errorf("server host is not a Service of the tenant's namespace %s", hostNamespace)
	}
	// The vcluster certificate carries <svc>.<namespace> (not the .svc forms).
	serverName := strings.TrimSuffix(host, ".svc")
	return &rest.Config{
		Host:            u.String(),
		BearerToken:     strings.TrimSpace(au.Token),
		TLSClientConfig: rest.TLSClientConfig{CAData: append([]byte(nil), cl.CertificateAuthorityData...)},
	}, serverName, nil
}

// Compositions lists every composition of the given Kinds in the child, across namespaces and
// served versions (one entry per object UID: the images of all versions are unioned, and the
// field is stale if any version says so). Kinds the child does not serve are skipped.
func (r *Reader) Compositions(ctx context.Context, ch disc.Child, kinds map[string]struct{}) ([]Composition, error) {
	cfg, err := r.config(ctx, ch)
	if err != nil {
		return nil, err
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrChildUnreadable, err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrChildUnreadable, err)
	}
	groups, err := dc.ServerGroups()
	if err != nil {
		return nil, fmt.Errorf("%w: discovery: %v", ErrChildUnreadable, err)
	}
	var versions []string
	for _, g := range groups.Groups {
		if g.Name == r.group() {
			for _, v := range g.Versions {
				versions = append(versions, v.Version)
			}
		}
	}
	sort.Strings(versions)
	byUID := map[string]*Composition{}
	var order []string
	for _, v := range versions {
		gv := schema.GroupVersion{Group: r.group(), Version: v}
		rl, err := dc.ServerResourcesForGroupVersion(gv.String())
		if err != nil {
			return nil, fmt.Errorf("%w: discovery %s: %v", ErrChildUnreadable, gv, err)
		}
		for _, res := range rl.APIResources {
			if strings.Contains(res.Name, "/") {
				continue
			}
			if _, want := kinds[res.Kind]; !want {
				continue
			}
			gvr := gv.WithResource(res.Name)
			var cont string
			for {
				l, err := dyn.Resource(gvr).List(ctx, metav1.ListOptions{Limit: pageSize, Continue: cont})
				if err != nil {
					return nil, classify(err, res.Kind)
				}
				for i := range l.Items {
					c := r.parse(&l.Items[i], res.Kind)
					if c.UID == "" {
						continue
					}
					merge(byUID, &order, c)
				}
				if cont = l.GetContinue(); cont == "" {
					break
				}
			}
		}
	}
	out := make([]Composition, 0, len(order))
	for _, uid := range order {
		out = append(out, *byUID[uid])
	}
	return out, nil
}

func classify(err error, kind string) error {
	if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) {
		return fmt.Errorf("%w: list %s refused: %v", ErrChildUnreadable, kind, err)
	}
	return fmt.Errorf("%w: list %s: %v", ErrChildUnreadable, kind, err)
}

func merge(by map[string]*Composition, order *[]string, c Composition) {
	cur, ok := by[c.UID]
	if !ok {
		cp := c
		by[c.UID] = &cp
		*order = append(*order, c.UID)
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

// parse reads status.<field>[].imageID and status.unrefreshedFields of one composition.
func (r *Reader) parse(u *unstructured.Unstructured, kind string) Composition {
	c := Composition{Kind: kind, UID: string(u.GetUID())}
	raw, found, _ := unstructured.NestedSlice(u.Object, "status", r.field())
	if found {
		c.HasField = true
		for _, it := range raw {
			if id, ok := it.(string); ok && id != "" {
				c.ImageIDs = append(c.ImageIDs, id)
			}
		}
	}
	un, _, _ := unstructured.NestedStringSlice(u.Object, "status", "unrefreshedFields")
	c.Stale = Unrefreshed(un, r.field())
	return c
}

// Unrefreshed reports whether the composition's status.unrefreshedFields names the field. The
// entries are accepted as the bare field name, a path ("status.<field>", "<field>[0]",
// "<field>.x") or with a leading dot or "status." prefix.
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
