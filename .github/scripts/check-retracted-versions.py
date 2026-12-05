#!/usr/bin/env python3
"""Publisher-side guard for retracted-versions.yaml.

installer's CI reads this repo's root retracted-versions.yaml (see installer's
.github/retraction-sources.yaml) and refuses a pin on a listed version. A malformed entry there
fails installer's gate for every pull request, so the file is checked here first, with the
installer's own rules (.github/scripts/check-retracted-versions.py: entry_versions, index_entries):

  - the file parses and `retracted` is a list (`retracted: []` declares no retractions);
  - each entry carries exactly one of `version:` or a NON-EMPTY `versions:` list, never both
    (a range is written as the explicit list of its versions);
  - `charts` is non-empty and names CHART names, each one a chart this repo publishes (the `name:`
    of a Chart.yaml matched by CHART_GLOBS), so the list cannot speak for another publisher;
  - every listed version (and `use`, when present) is a real release: a bare X.Y.Z git tag.
  - unless ANNOTATION_OPTIONAL, every published Chart.yaml carries
    `org.opencontainers.image.source` = SOURCE_URL: installer attributes a chart to its publisher
    through that annotation of the PUBLISHED chart.

Run: python3 .github/scripts/check-retracted-versions.py [--self-test] [--file PATH] [--no-tags]
"""
import pathlib
import re
import subprocess
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
# Where the charts this repo publishes live.
CHART_GLOBS = ["helm/*/Chart.yaml"]
# The value installer expects in each published chart's annotations.
SOURCE_URL = "https://github.com/krateo-platformops/cmp-usage-collector"
SOURCE_KEY = "org.opencontainers.image.source"
# True when release tooling stamps the annotation at package time, so the source Chart.yaml need not carry it.
ANNOTATION_OPTIONAL = False
SEMVER = re.compile(r"^\d+\.\d+\.\d+$")


def entry_versions(entry):
    """installer's entry_versions: the versions an entry retracts, or None for an invalid shape."""
    one, many = entry.get("version"), entry.get("versions")
    if one is not None and many is not None:
        return None
    if one is not None:
        return [str(one)]
    if isinstance(many, list) and many:
        return [str(v) for v in many]
    return None


def published_charts():
    out = {}
    for pattern in CHART_GLOBS:
        for f in sorted(ROOT.glob(pattern)):
            doc = yaml.safe_load(f.read_text())
            out[doc["name"]] = doc
    return out


def git_tags():
    r = subprocess.run(["git", "-C", str(ROOT), "tag", "--list"], capture_output=True, text=True, check=True)
    return set(r.stdout.split())


def check_doc(doc, published, tags):
    """Returns a list of error strings; tags=None skips the real-release check."""
    errs = []
    if not isinstance(doc, dict) or not isinstance(doc.get("retracted"), list):
        return ["`retracted` must be a list (write `retracted: []` for none)"]
    for i, e in enumerate(doc["retracted"]):
        if not isinstance(e, dict):
            errs.append("entry %d is not a mapping" % i)
            continue
        vers = entry_versions(e)
        if vers is None:
            errs.append("entry %d: exactly one of `version:` or a non-empty `versions:` list is required" % i)
            vers = []
        charts = e.get("charts")
        if not isinstance(charts, list) or not charts:
            errs.append("entry %d: `charts` must be a non-empty list of chart names" % i)
            charts = []
        for c in charts:
            if str(c) not in published:
                errs.append("entry %d: chart %r is not published by this repo (published: %s)"
                            % (i, c, ", ".join(sorted(published))))
        check = list(vers) + ([str(e["use"])] if e.get("use") else [])
        for v in check:
            if not SEMVER.match(v):
                errs.append("entry %d: %r is not a plain X.Y.Z version" % (i, v))
            elif tags is not None and v not in tags:
                errs.append("entry %d: %s is not a release tag of this repo" % (i, v))
    return errs


def check_annotations(published):
    if ANNOTATION_OPTIONAL:
        return []
    errs = []
    for name, doc in sorted(published.items()):
        got = (doc.get("annotations") or {}).get(SOURCE_KEY)
        if got != SOURCE_URL:
            errs.append("chart %s: annotations.%s is %r, want %r" % (name, SOURCE_KEY, got, SOURCE_URL))
    return errs


def self_test(published):
    """The checker must refuse what installer refuses, and accept the empty list."""
    pub = {"a": {}, "b": {}}
    tags = {"1.0.0", "1.0.1"}
    cases = [
        ("empty list accepted", {"retracted": []}, 0),
        ("one version accepted", {"retracted": [{"version": "1.0.0", "charts": ["a"], "use": "1.0.1"}]}, 0),
        ("versions list accepted", {"retracted": [{"versions": ["1.0.0", "1.0.1"], "charts": ["a", "b"]}]}, 0),
        ("both version and versions refused", {"retracted": [{"version": "1.0.0", "versions": ["1.0.0"], "charts": ["a"]}]}, 1),
        ("neither refused", {"retracted": [{"charts": ["a"]}]}, 1),
        ("empty versions refused", {"retracted": [{"versions": [], "charts": ["a"]}]}, 1),
        ("no charts refused", {"retracted": [{"version": "1.0.0"}]}, 1),
        ("chart this repo does not publish refused", {"retracted": [{"version": "1.0.0", "charts": ["zzz"]}]}, 1),
        ("version that is not a tag refused", {"retracted": [{"version": "9.9.9", "charts": ["a"]}]}, 1),
        ("missing key refused", {}, 1),
        ("null list refused", {"retracted": None}, 1),
    ]
    bad = 0
    for name, doc, want in cases:
        got = len(check_doc(doc, pub, tags))
        ok = got == want
        bad += not ok
        print("%s  self-test: %s (%d error(s), want %d)" % ("ok  " if ok else "FAIL", name, got, want))
    ok = bool(published)
    bad += not ok
    print("%s  this repo publishes charts: %s" % ("ok  " if ok else "FAIL", ", ".join(sorted(published))))
    return bad


def main():
    published = published_charts()
    if "--self-test" in sys.argv:
        return 1 if self_test(published) else 0
    path = pathlib.Path(sys.argv[sys.argv.index("--file") + 1]) if "--file" in sys.argv else ROOT / "retracted-versions.yaml"
    tags = None if "--no-tags" in sys.argv else git_tags()
    if tags is not None and not tags:
        print("FAIL  no git tags: fetch them (actions/checkout fetch-depth: 0), or listed versions cannot be verified")
        return 1
    errs = check_doc(yaml.safe_load(path.read_text()), published, tags) + check_annotations(published)
    doc = yaml.safe_load(path.read_text())
    n = len(doc.get("retracted") or []) if isinstance(doc, dict) else 0
    for e in errs:
        print("FAIL  " + e)
    print("%s: %d entr%s, publishes %s, %d error(s)" % (path.name, n, "y" if n == 1 else "ies",
                                                         ", ".join(sorted(published)), len(errs)))
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
