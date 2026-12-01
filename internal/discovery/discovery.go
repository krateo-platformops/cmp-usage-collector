// Package discovery finds, from the parent cluster alone, every tenant child and the OpenStack
// installations inside it, and maps the URLs an installation advertises onto the host-side
// Services the collector may connect to.
//
// The tenant comes only from the parent: the krateo.io/tenant-user label of the host
// namespace the child's vcluster runs in (set by the tenant onboarding policy; tenants cannot
// change namespace labels). Nothing read from inside the child ever names the tenant.
//
// A child is a vcluster in that namespace. vcluster syncs each child Service onto the host as
// <name>-x-<namespace>-x-<vcluster> (hashed when longer than 63 characters), labelled
// vcluster.loft.sh/managed-by=<vcluster> and annotated with the child object's name and
// namespace (vcluster pkg/util/translate/types.go). Those annotations are written by the
// syncer and are not copied from the child object, so they identify the child Service
// whatever its host name is.
package discovery

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Labels and annotations read by discovery.
const (
	TenantLabel     = "krateo.io/tenant"
	TenantUserLabel = "krateo.io/tenant-user"

	ManagedByLabel       = "vcluster.loft.sh/managed-by"
	ObjectNameAnnot      = "vcluster.loft.sh/object-name"
	ObjectNamespaceAnnot = "vcluster.loft.sh/object-namespace"
)

// Options configures discovery.
type Options struct {
	// KeystoneService is the child Service that marks an OpenStack installation
	// (OpenStack-Helm keystone: keystone-api).
	KeystoneService string
	// ChildClusterDomain is the child's cluster domain (vcluster default: cluster.local).
	ChildClusterDomain string
	// HostClusterDomain is the parent's cluster domain.
	HostClusterDomain string
}

// Install is one OpenStack installation in a child: the child namespace its keystone runs in.
type Install struct {
	Namespace string
}

// Child is one tenant child cluster.
type Child struct {
	Tenant        string // the parent's tenant id (namespace label krateo.io/tenant-user)
	HostNamespace string // the tenant namespace the vcluster runs in
	VCluster      string // vcluster name (= release name = API Service name)
	Installs      []Install
	services      map[childRef]corev1.Service
	opts          Options
}

// Key identifies a child install for state tracking.
func (c Child) Key(in Install) string { return c.HostNamespace + "/" + c.VCluster + "/" + in.Namespace }

// Skipped is a tenant namespace discovery could not use, with the reason.
type Skipped struct {
	Namespace string
	Reason    string
}

type childRef struct{ namespace, name string }

// Discover lists tenant namespaces and the children in them.
func Discover(ctx context.Context, c client.Reader, o Options) ([]Child, []Skipped, error) {
	var nss corev1.NamespaceList
	if err := c.List(ctx, &nss, client.MatchingLabels{TenantLabel: "true"}); err != nil {
		return nil, nil, fmt.Errorf("list tenant namespaces: %w", err)
	}
	var children []Child
	var skipped []Skipped
	for _, ns := range nss.Items {
		if ns.DeletionTimestamp != nil {
			continue
		}
		tenant := ns.Labels[TenantUserLabel]
		if tenant == "" {
			skipped = append(skipped, Skipped{Namespace: ns.Name, Reason: "namespace has no " + TenantUserLabel + " label"})
			continue
		}
		var svcs corev1.ServiceList
		if err := c.List(ctx, &svcs, client.InNamespace(ns.Name), client.HasLabels{ManagedByLabel}); err != nil {
			return nil, nil, fmt.Errorf("list services in %s: %w", ns.Name, err)
		}
		byVC := map[string]map[childRef]corev1.Service{}
		for _, s := range svcs.Items {
			vc := s.Labels[ManagedByLabel]
			name, cns := s.Annotations[ObjectNameAnnot], s.Annotations[ObjectNamespaceAnnot]
			if vc == "" || name == "" || cns == "" {
				continue
			}
			if byVC[vc] == nil {
				byVC[vc] = map[childRef]corev1.Service{}
			}
			byVC[vc][childRef{cns, name}] = s
		}
		for vc, m := range byVC {
			ch := Child{Tenant: tenant, HostNamespace: ns.Name, VCluster: vc, services: m, opts: o}
			for ref := range m {
				if ref.name == o.KeystoneService {
					ch.Installs = append(ch.Installs, Install{Namespace: ref.namespace})
				}
			}
			sort.Slice(ch.Installs, func(i, j int) bool { return ch.Installs[i].Namespace < ch.Installs[j].Namespace })
			children = append(children, ch)
		}
	}
	sort.Slice(children, func(i, j int) bool {
		if children[i].HostNamespace != children[j].HostNamespace {
			return children[i].HostNamespace < children[j].HostNamespace
		}
		return children[i].VCluster < children[j].VCluster
	})
	return children, skipped, nil
}

// Mapper returns the URL rewrite for this child: a URL naming a child Service
// (<svc>.<ns>[.svc[.<child domain>]]) becomes the same URL on the host-side Service vcluster
// synced it to, in this child's host namespace. Everything else is refused:
//   - any host that is not a Service of THIS child (another namespace, another tenant, an IP,
//     a public hostname, the parent's own Services);
//   - a synced Service without a selector (its endpoints are copied from the child, so they
//     can be any address) or of type ExternalName (a DNS alias to anywhere). With a selector,
//     Kubernetes only ever routes to pods of the Service's own namespace, i.e. this tenant's.
func (c Child) Mapper() func(raw string) (string, error) {
	return func(raw string) (string, error) {
		u, err := url.Parse(raw)
		if err != nil {
			return "", fmt.Errorf("unparseable URL")
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return "", fmt.Errorf("scheme %q not allowed", u.Scheme)
		}
		host := u.Hostname()
		if net.ParseIP(host) != nil {
			return "", fmt.Errorf("host %s is an IP address, not a child Service", host)
		}
		name, ns, ok := c.splitServiceHost(host)
		if !ok {
			return "", fmt.Errorf("host %s is not a child cluster Service name", host)
		}
		s, ok := c.services[childRef{ns, name}]
		if !ok {
			return "", fmt.Errorf("child Service %s/%s has no host-side Service in %s", ns, name, c.HostNamespace)
		}
		if s.Spec.Type == corev1.ServiceTypeExternalName || len(s.Spec.Selector) == 0 {
			return "", fmt.Errorf("host Service %s/%s has no pod selector (type %s): refused", c.HostNamespace, s.Name, s.Spec.Type)
		}
		hd := c.opts.HostClusterDomain
		if hd == "" {
			hd = "cluster.local"
		}
		newHost := s.Name + "." + c.HostNamespace + ".svc." + hd
		if p := u.Port(); p != "" {
			newHost = net.JoinHostPort(newHost, p)
		}
		u.Host = newHost
		return u.String(), nil
	}
}

// HasService reports whether the child runs a Service with that name in that namespace (as
// the parent sees it: synced onto the host by vcluster).
func (c Child) HasService(namespace, name string) bool {
	_, ok := c.services[childRef{namespace, name}]
	return ok
}

// splitServiceHost accepts <svc>.<ns>, <svc>.<ns>.svc and <svc>.<ns>.svc.<child domain>.
func (c Child) splitServiceHost(host string) (name, ns string, ok bool) {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	cd := c.opts.ChildClusterDomain
	if cd == "" {
		cd = "cluster.local"
	}
	host = strings.TrimSuffix(host, ".svc."+cd)
	host = strings.TrimSuffix(host, ".svc")
	parts := strings.Split(host, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// APIServer is the host-side address of this child's API server (the vcluster Service, port
// 443) and the TLS server name its certificate carries (<vcluster>.<namespace>; vcluster 0.36
// does not put the .svc forms in its SANs).
func (c Child) APIServer() (hostURL, serverName string) {
	hd := c.opts.HostClusterDomain
	if hd == "" {
		hd = "cluster.local"
	}
	return "https://" + c.VCluster + "." + c.HostNamespace + ".svc." + hd + ":443", c.VCluster + "." + c.HostNamespace
}
