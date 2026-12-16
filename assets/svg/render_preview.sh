#!/usr/bin/env bash
# Render poster-adtm.svg -> /tmp/poster-adtm.png via headless Chrome.
# Inlines the SVG into an HTML doc so nested <image href> resources load.
set -e
cd "$(dirname "$0")"
SVG="${1:-poster-adtm.svg}"
OUT="${2:-/tmp/poster-adtm.png}"
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
{ echo '<!doctype html><html><head><meta charset="utf-8"><style>html,body{margin:0;padding:0}svg{display:block;width:900px;height:1200px}</style></head><body>'
  cat "$SVG"
  echo '</body></html>'; } > _preview.html
"$CHROME" --headless --disable-gpu --no-sandbox --hide-scrollbars \
  --force-device-scale-factor=2 --window-size=900,1200 \
  --virtual-time-budget=4000 \
  --screenshot="$OUT" "file://$PWD/_preview.html" 2>/dev/null
echo "rendered $SVG -> $OUT"
