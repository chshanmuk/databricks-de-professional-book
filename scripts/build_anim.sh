#!/usr/bin/env bash
# Assemble an animation page: build_anim.sh <name> "<title>" "<subtitle>"
# Reads <name>.svg.part and <name>.steps.js from docs/assets/animations/src/
set -euo pipefail
D="$(cd "$(dirname "$0")/../docs/assets/animations" && pwd)"
n="$1"; t="$2"; s="$3"
{ sed -e "s|TITLE|$t|g" -e "s|SUB|$s|g" "$D/_head.txt"; cat "$D/src/$n.svg.part"; cat "$D/_foot.txt";
  echo "<script>"; cat "$D/src/$n.steps.js"; echo "</script></body></html>"; } > "$D/$n.html"
echo "built $n.html"
