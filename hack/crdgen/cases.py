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

    with open(os.path.join(out, "cases.tsv"), "w") as f:
        for c in cases:
            f.write("\t".join(c) + "\n")
    print(f"{len(cases)} cases ({sum(1 for c in cases if c[0] == 'refuse')} refusals)")


main()
