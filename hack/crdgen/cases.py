#!/usr/bin/env python3
"""Write the custom resources hack/crdgen-live.sh sends to a kube-apiserver that serves the generated CRD.

The base CR is the chart's own values.yaml (what a composition with no overrides carries) with the platform
source's required object left for each case to set. Every case is a (verdict, file, label, message) row in
OUTDIR/cases.tsv; `message` is a text the refusal must contain.

Usage: cases.py VALUES.yaml CRD.yaml OUTDIR
"""
import copy, json, os, sys
import yaml

RULE = "hostMeter.indexWriter.platform.enabled=true requires"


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
    base.setdefault("hostMeter", {})["enabled"] = True
    base["hostMeter"].setdefault("indexWriter", {})["enabled"] = True
    plat = base["hostMeter"]["indexWriter"].setdefault("platform", {})
    plat["enabled"] = False
    plat["object"] = {"group": "composition.krateo.io", "version": "", "resource": "installers", "namespace": "", "name": ""}

    cases = []

    def emit(verdict, label, mutate, message=""):
        spec = copy.deepcopy(base)
        mutate(spec["hostMeter"]["indexWriter"]["platform"])
        fn = f"case-{len(cases):03d}.json"
        doc = {"apiVersion": api, "kind": kind, "metadata": {"name": f"case-{len(cases):03d}", "namespace": "default"}, "spec": spec}
        json.dump(doc, open(os.path.join(out, fn), "w"))
        cases.append((verdict, fn, label, message))

    def full(p):
        p["enabled"] = True
        p["object"].update(version="v1", namespace="krateo-system", name="installer")

    def set_(**kv):
        def f(p):
            full(p)
            for k, v in kv.items():
                if v is None:
                    p["object"].pop(k, None)
                else:
                    p["object"][k] = v
        return f

    # What a valid values file does.
    emit("accept", "platform source off, no object (the default)", lambda p: None)
    emit("accept", "enabled with version, namespace and name", full)
    emit("accept", "enabled; group and resource left to the chart defaults", set_(group=None, resource=None))

    # The invalid ones: each must be refused by the rule on the platform node, with its message.
    def no_object(p):
        p["enabled"] = True
        p.pop("object")
    emit("refuse", "enabled without an object", no_object, RULE)
    for k in ("version", "namespace", "name"):
        emit("refuse", f"enabled, object.{k} empty", set_(**{k: ""}), RULE)
        emit("refuse", f"enabled, object.{k} absent", set_(**{k: None}), RULE)
    for k in ("group", "resource"):
        emit("refuse", f"enabled, object.{k} empty", set_(**{k: ""}), RULE)

    with open(os.path.join(out, "cases.tsv"), "w") as f:
        for c in cases:
            f.write("\t".join(c) + "\n")
    print(f"{len(cases)} cases ({sum(1 for c in cases if c[0] == 'refuse')} refusals)")


main()
