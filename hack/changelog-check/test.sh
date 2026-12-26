#!/usr/bin/env bash
# Proves check.sh fires on planted bad changelogs and passes on good ones.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
cd "$tmp" && git init -q . && git -c user.email=t@t -c user.name=t commit -q --allow-empty -m x && git tag 0.4.1
fail=0
expect() { # want_rc file
  "$here/check.sh" "$2" >/dev/null 2>&1; got=$?
  if [ "$got" != "$1" ]; then echo "FAIL: $2 exit $got, want $1"; fail=1; else echo "ok: $2"; fi
}
expect 1 "$here/testdata/bad-tagged-unreleased.md"
expect 1 "$here/testdata/bad-untagged-unreleased.md"
expect 1 "$here/testdata/bad-spelling.md"
expect 0 "$here/testdata/good.md"
expect 0 "$here/../../CHANGELOG.md"
# A release from 0.8.0 on has a section of its own.
git tag 0.9.0
printf '# Changelog\n\n## Unreleased\n\n- a\n' > no-heading.md
printf '# Changelog\n\n## Unreleased\n\n## 0.9.0\n\n- a\n' > heading.md
expect 1 no-heading.md
expect 0 heading.md
exit $fail
