#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

# ── Pre-flight checks ──────────────────────────────────────────────

# Venv
if [[ ! -d ".venv" ]]; then
    echo -e "${RED}Error:${NC} No virtual environment found. Run ${YELLOW}./setup.sh${NC} first."
    exit 1
fi

if ! .venv/bin/python3 -c "import pandas" &>/dev/null; then
    echo -e "${RED}Error:${NC} Venv is missing packages. Run ${YELLOW}./setup.sh${NC} to fix."
    exit 1
fi

# Chrome
if ! curl -s --max-time 2 "http://127.0.0.1:9222/json/version" &>/dev/null; then
    echo -e "${RED}Error:${NC} Chrome not detected on port 9222. Run ${YELLOW}./start_chrome.sh${NC} first."
    exit 1
fi

# MySQL (warn only — scraper works without it using CSV)
if ! docker exec x-scraper-v2-mysql mysqladmin ping -h localhost -uxuser -pxpass --silent &>/dev/null 2>&1; then
    if grep -q "enabled: true" config/config.yaml 2>/dev/null; then
        echo -e "${YELLOW}Warning:${NC} MySQL is not running but db.enabled is true in config."
        echo -e "         Run ${YELLOW}docker compose up -d${NC} or set db.enabled to false."
        echo ""
    fi
fi

# Config
if [[ ! -f "config/config.yaml" ]]; then
    echo -e "${RED}Error:${NC} config/config.yaml not found. Run ${YELLOW}./setup.sh${NC} first."
    exit 1
fi

# ── Start ───────────────────────────────────────────────────────────

echo "Starting X (Twitter) Monitor..."
echo "Press Ctrl+C to stop"
echo ""

source .venv/bin/activate
exec python3 main.py --config config/config.yaml "$@"
