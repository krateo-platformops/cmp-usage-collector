#!/usr/bin/env python3
"""Generates internal/health/testdata/upstream_golden.json: the health rows the OpenStack
blueprint's contract emitter (collect_health) produces for fixed inputs, so the collector's
golden test (internal/health/golden_test.go) can compare its rows to them field by field.

The emitter is run as it is: only its network call (request) and the clock are replaced, by
stubs that answer each URL with the outcome the case declares, raising exactly what urllib
raises for it (HTTPError for a status urllib does not return, socket.timeout, URLError,
http.client.RemoteDisconnected).

Usage (the emitter at the pinned blueprint commit, fetched read-only):
  gh api 'repos/krateo-blueprints/krateo-openstack-blueprint/contents/blueprints/openstack/chart/files/contract-emitter.py?ref=<sha>' \
    --jq .content | base64 -d > /tmp/emitter/contract-emitter.py
  python3 -I hack/health-golden/gen.py /tmp/emitter/contract-emitter.py <sha> > internal/health/testdata/upstream_golden.json
"""
import http.client
import importlib.util
import json
import os
import socket
import sys
import urllib.error

EMITTER, REF = sys.argv[1], sys.argv[2]
NOW = 1793531125  # 2026-11-01 11:05:25 UTC: mid-window, so the window start is 11:05:00

os.environ.update({"ORG": "default", "SERVICE_NAME": "openstack", "INTERVAL": "1m", "OS_INTERFACE": "internal"})
spec = importlib.util.spec_from_file_location("emitter", EMITTER)
em = importlib.util.module_from_spec(spec)
spec.loader.exec_module(em)
em.time.time = lambda: NOW

K = "http://keystone-api.openstack.svc.cluster.local:5000/v3"


def ep(url, iface="internal"):
    return {"interface": iface, "region": "RegionOne", "url": url}


CASES = [
    {
        "name": "every outcome",
        "auth_url": K,
        "catalog": [
            {"type": "identity", "name": "keystone", "endpoints": [ep("http://public.example/v3", "public"), ep(K)]},
            {"type": "image", "name": "glance", "endpoints": [ep("http://glance-api.openstack.svc.cluster.local:9292")]},
            {"type": "compute", "name": "nova", "endpoints": [ep("http://nova-api.openstack.svc.cluster.local:8774/v2.1/%(tenant_id)s")]},
            {"type": "placement", "name": "placement", "endpoints": [ep("http://placement-api.openstack.svc.cluster.local:8778")]},
            {"type": "network", "name": "neutron", "endpoints": [ep("http://neutron-server.openstack.svc.cluster.local:9696")]},
            {"type": "volumev3", "name": "cinderv3", "endpoints": [ep("http://cinder-api.openstack.svc.cluster.local:8776/v3/%(tenant_id)s")]},
            {"type": "orchestration", "name": "heat", "endpoints": [ep("http://heat-api.openstack.svc.cluster.local:8004/v1/%(tenant_id)s")]},
            {"type": "key-manager", "name": "barbican", "endpoints": [ep("http://barbican-api.openstack.svc.cluster.local:9311")]},
            {"type": "dns", "name": "designate", "endpoints": [ep("http://designate-api.openstack.svc.cluster.local:9001")]},
            {"type": "load-balancer", "name": "octavia", "endpoints": [ep("http://octavia-api.openstack.example/", "public")]},
            {"name": "typeless", "endpoints": [ep("http://typeless.openstack.svc.cluster.local:1")]},
        ],
        "outcomes": {
            K: 200,
            "http://glance-api.openstack.svc.cluster.local:9292": 300,
            "http://nova-api.openstack.svc.cluster.local:8774/v2.1/%(tenant_id)s": 401,
            "http://placement-api.openstack.svc.cluster.local:8778": 403,
            "http://neutron-server.openstack.svc.cluster.local:9696": 404,
            "http://cinder-api.openstack.svc.cluster.local:8776/v3/%(tenant_id)s": 503,
            "http://heat-api.openstack.svc.cluster.local:8004/v1/%(tenant_id)s": "timeout",
            "http://barbican-api.openstack.svc.cluster.local:9311": "URLError",
            "http://designate-api.openstack.svc.cluster.local:9001": "RemoteDisconnected",
            "http://typeless.openstack.svc.cluster.local:1": 200,
        },
    },
    {
        "name": "healthy",
        "auth_url": K,
        "catalog": [
            {"type": "identity", "endpoints": [ep(K)]},
            {"type": "image", "endpoints": [ep("http://glance-api.openstack.svc.cluster.local:9292")]},
        ],
        "outcomes": {K: 200, "http://glance-api.openstack.svc.cluster.local:9292": 300},
    },
    {
        "name": "warning only",
        "auth_url": K,
        "catalog": [
            {"type": "identity", "endpoints": [ep(K)]},
            {"type": "network", "endpoints": [ep("http://neutron-server.openstack.svc.cluster.local:9696")]},
        ],
        "outcomes": {K: 200, "http://neutron-server.openstack.svc.cluster.local:9696": 400},
    },
    {
        "name": "no internal endpoint: the auth URL is probed as identity",
        "auth_url": K,
        "catalog": [{"type": "identity", "endpoints": [ep("http://public.example/v3", "public")]}],
        "outcomes": {K: 500},
    },
]


def stub(case):
    def request(method, url, token=None, body=None, headers=None, timeout=15):
        o = case["outcomes"][url]
        if o == "timeout":
            raise socket.timeout("timed out")
        if o == "URLError":
            raise urllib.error.URLError(ConnectionRefusedError(111, "Connection refused"))
        if o == "RemoteDisconnected":
            raise http.client.RemoteDisconnected("Remote end closed connection without response")
        if 200 <= o < 300:
            return o, {}, b"{}"
        # urlopen returns only 2xx; any other status it does not follow raises HTTPError.
        raise urllib.error.HTTPError(url, o, "status", {}, None)
    return request


out = {"emitter": "krateo-blueprints/krateo-openstack-blueprint blueprints/openstack/chart/files/contract-emitter.py@" + REF,
       "now": NOW, "org": "default", "service": "openstack", "interval": "1m", "interface": "internal", "cases": []}
for case in CASES:
    em.request = stub(case)
    rows = em.collect_health(case["auth_url"], "token", case["catalog"])
    out["cases"].append({**case, "rows": rows})
json.dump(out, sys.stdout, indent=1, sort_keys=True)
print()
