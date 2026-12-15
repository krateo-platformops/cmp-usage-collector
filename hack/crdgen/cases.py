#!/usr/bin/env python3
"""Write the custom resources hack/crdgen-live.sh sends to a kube-apiserver that serves the generated CRD.

The base CR is the chart's own values.yaml (what a composition with no overrides carries) with the child reader
switched on. Every case is a (verdict, file, label, message) row in OUTDIR/cases.tsv; `message` is a text the refusal
must contain.

Usage: cases.py VALUES.yaml CRD.yaml OUTDIR
"""
import copy, json, os, sys
import yaml

RULE = "childReader.networkPolicy.enabled=true requires"
NOTHING = "nothing to deploy"


def drop_nulls(v):
    if isinstance(v, dict):
        return {k: drop_nulls(x) for k, x in v.items() if x is not None}
    if isinstance(v, list):
        return [drop_nulls(x) for x in v]
    return v


def main():
    values = drop_nulls(yaml.safe_load(open(sys.argv[1])))
    crd = yaml.safe_load(open(sys.argv[2]))
    out = sys.argv[3]
    os.makedirs(out, exist_ok=True)
    ver = next(x for x in crd["spec"]["versions"] if x.get("served", True))
    api, kind = f"{crd['spec']['group']}/{ver['name']}", crd["spec"]["names"]["kind"]

    base = copy.deepcopy(values)
    base.setdefault("showback", {})["url"] = "http://showback.invalid:8080"
    base.setdefault("childReader", {})["enabled"] = True

    cases = []

    def emit(verdict, label, mutate, message=""):
        spec = copy.deepcopy(base)
        mutate(spec["childReader"]["networkPolicy"])
        fn = f"case-{len(cases):03d}.json"
        doc = {"apiVersion": api, "kind": kind, "metadata": {"name": f"case-{len(cases):03d}", "namespace": "default"}, "spec": spec}
        json.dump(doc, open(os.path.join(out, fn), "w"))
        cases.append((verdict, fn, label, message))

    peer = [{"ipBlock": {"cidr": "10.8.0.0/16"}}]

    def on(to=None, drop_child_api=False):
        def f(p):
            p["enabled"] = True
            if drop_child_api:
                p.pop("childAPI", None)
            elif to is not None:
                p.setdefault("childAPI", {})["to"] = to
        return f

    # What a valid values file does.
    emit("accept", "network policy off (the default)", lambda p: None)
    emit("accept", "network policy on with a child API peer", on(peer))
    emit("accept", "network policy off with no child API peer", lambda p: p.update(enabled=False))

    # The invalid ones: each must be refused by the rule on the networkPolicy node, with its message.
    emit("refuse", "enabled without childAPI", on(drop_child_api=True), RULE)
    emit("refuse", "enabled, childAPI.to empty", on([]), RULE)
    emit("refuse", "enabled, childAPI.to absent", lambda p: (p.update(enabled=True), p.get("childAPI", {}).pop("to", None)), RULE)

    # The CR the installer emits: only these keys, no defaults from values.yaml (the CRD carries none, because the
    # schema declares no `default`). Root `required` must not refuse it; the "something to deploy" rule must hold
    # with `collector` absent (absent collector.enabled means true, as in values.yaml).
    def emit_spec(verdict, label, spec, message=""):
        fn = f"case-{len(cases):03d}.json"
        doc = {"apiVersion": api, "kind": kind, "metadata": {"name": f"case-{len(cases):03d}", "namespace": "default"}, "spec": spec}
        json.dump(doc, open(os.path.join(out, fn), "w"))
        cases.append((verdict, fn, label, message))

    url = {"url": "http://showback.krateo-system.svc.cluster.local:8080"}

    def minimal(collector=None, host=None, reader=None):
        s = {"showback": dict(url)}
        for key, v in (("collector", collector), ("hostMeter", host), ("childReader", reader)):
            if v is not None:
                s[key] = {"enabled": v}
        return s

    emit_spec("accept", "minimal installer CR (collector off, host meter and child reader on)", minimal(False, True, True))
    emit_spec("accept", "minimal CR, collector absent, host meter on", minimal(None, True, None))
    emit_spec("accept", "minimal CR, collector absent only", minimal(None, None, None))
    emit_spec("accept", "minimal CR, collector off, child reader on", minimal(False, None, True))
    emit_spec("refuse", "all three enabled false", minimal(False, False, False), NOTHING)
    emit_spec("refuse", "collector off, others absent", minimal(False, None, None), NOTHING)
    emit_spec("refuse", "collector off, host meter off, child reader absent", minimal(False, False, None), NOTHING)
    emit_spec("refuse", "collector off, hostMeter and childReader present without enabled", {"showback": dict(url), "collector": {"enabled": False}, "hostMeter": {}, "childReader": {}}, NOTHING)

    with open(os.path.join(out, "cases.tsv"), "w") as f:
        for c in cases:
            f.write("\t".join(c) + "\n")
    print(f"{len(cases)} cases ({sum(1 for c in cases if c[0] == 'refuse')} refusals)")


main()
