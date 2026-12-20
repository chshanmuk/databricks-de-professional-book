#!/usr/bin/env bash
# Build the site in a scratch copy, adding stub pages for chapters not written yet.
set -euo pipefail
SRC="$(cd "$(dirname "$0")/.." && pwd)"
rm -rf /tmp/bookcheck && cp -r "$SRC" /tmp/bookcheck && cd /tmp/bookcheck
grep -oE '[a-z0-9/_-]+\.md' mkdocs.yml | sort -u | while read -r p; do
  [ -f "docs/$p" ] || printf '# %s\n\nStub.\n' "$p" > "docs/$p"
done
NO_MKDOCS_2_WARNING=1 mkdocs build --strict 2>&1 | grep -vE '^INFO' || true
