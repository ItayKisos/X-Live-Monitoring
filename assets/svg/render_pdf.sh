#!/usr/bin/env bash
# Render poster-adtm.svg -> poster-adtm.pdf at the physical 90x120 cm size.
# Inlines the SVG so nested <image href> resources load under headless Chrome.
set -e
cd "$(dirname "$0")"
SVG="${1:-poster-adtm.svg}"
OUT="${2:-poster-adtm.pdf}"
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
{ echo '<!doctype html><html><head><meta charset="utf-8"><style>'
  echo '@page{size:90cm 120cm;margin:0}html,body{margin:0;padding:0}'
  echo 'svg{display:block;width:90cm;height:120cm}</style></head><body>'
  cat "$SVG"
  echo '</body></html>'; } > _print.html
"$CHROME" --headless --disable-gpu --no-sandbox \
  --virtual-time-budget=5000 --no-pdf-header-footer \
  --print-to-pdf="$OUT" "file://$PWD/_print.html" 2>/dev/null
rm -f _print.html
echo "rendered $SVG -> $OUT"
