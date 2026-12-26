#!/usr/bin/env bash
# Fails when a CHANGELOG section marked unreleased carries a version number, or when a release tag has no section of its own.
#   - "## <version> (unreleased)" is refused: an unreleased section is exactly "## Unreleased".
#   - the message says so when that version is already a git tag (the drift this guards against).
#   - every x.y.z tag from FIRST on needs the heading "## x.y.z": before tagging, move the Unreleased entries under it.
#     Earlier releases are not checked.
# Usage: check.sh [CHANGELOG.md]   (git tags are read from the current repository, if any)
set -euo pipefail
file=${1:-CHANGELOG.md}
[ -f "$file" ] || { echo "::error::$file not found"; exit 2; }
tags=$(git tag 2>/dev/null || true)
rc=0
while IFS= read -r line; do
  case "$line" in '## '*) ;; *) continue ;; esac
  lower=$(printf '%s' "$line" | tr '[:upper:]' '[:lower:]')
  case "$lower" in *unreleased*) ;; *) continue ;; esac
  if [ "$lower" = "## unreleased" ]; then
    [ "$line" = "## Unreleased" ] || { echo "::error::'$line' must be spelled '## Unreleased'"; rc=1; }
    continue
  fi
  ver=$(printf '%s' "$line" | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+' | head -1 || true)
  if [ -n "$ver" ] && printf '%s\n' "$tags" | grep -qx "$ver"; then
    echo "::error::'$line': $ver is already a released tag; move its entries under '## $ver' and keep new ones under '## Unreleased'"
  else
    echo "::error::'$line': an unreleased section carries no version number; use '## Unreleased'"
  fi
  rc=1
done < "$file"

FIRST=0.8.0
for tag in $(printf '%s\n' "$tags" | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' || true); do
  [ "$(printf '%s\n%s\n' "$FIRST" "$tag" | sort -V | head -1)" = "$FIRST" ] || continue
  grep -qxF "## $tag" "$file" || { echo "::error::release $tag has no '## $tag' section in $file"; rc=1; }
done
exit $rc
