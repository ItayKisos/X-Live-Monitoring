#!/usr/bin/env bash
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
NC='\033[0m'

ERRORS=0

pass() { echo -e "  ${GREEN}✔${NC} $1"; }
fail() { echo -e "  ${RED}✘${NC} $1"; ERRORS=$((ERRORS + 1)); }
warn() { echo -e "  ${YELLOW}!${NC} $1"; }

echo -e "${BOLD}Pre-flight checks${NC}"
echo ""

# 1. Python venv
if [[ -d ".venv" ]] && .venv/bin/python3 -c "import pandas, selenium, yaml, sqlalchemy, pymysql, x_user_id_live_resolver" &>/dev/null; then
    pass "Python venv OK — all packages installed"
elif [[ -d ".venv" ]]; then
    fail "Venv exists but missing packages — run: ./setup.sh"
else
    fail "No venv found — run: ./setup.sh"
fi

if pgrep -f "worker.run_x_id_worker" >/dev/null 2>&1; then
    pass "X ID worker is running"
else
    warn "X ID worker is not running yet; ./start_dashboard.sh starts it automatically"
fi

# 2. Chrome with remote debugging
if curl -s --max-time 2 "http://127.0.0.1:9222/json/version" &>/dev/null; then
    pass "Chrome is running with remote debugging on port 9222"
else
    fail "Chrome not detected on port 9222 — run: ./start_chrome.sh"
fi

# 3. MySQL
if docker exec x-scraper-v2-mysql mysqladmin ping -h localhost -uxuser -pxpass --silent &>/dev/null 2>&1; then
    pass "MySQL is running and reachable"
else
    fail "MySQL not reachable — run: ./setup.sh (or docker compose up -d)"
fi

# 4. Config file
if [[ -f "config/config.yaml" ]]; then
    if grep -q "example_user" config/config.yaml; then
        warn "config/config.yaml has placeholder values — edit before running"
    else
        pass "config/config.yaml looks configured"
    fi
else
    fail "config/config.yaml not found — run: ./setup.sh"
fi

# 5. DB enabled
if grep -q "enabled: true" config/config.yaml 2>/dev/null; then
    pass "Database persistence is enabled"
else
    warn "Database persistence is disabled — set db.enabled: true in config to use MySQL"
fi

echo ""
if [[ $ERRORS -eq 0 ]]; then
    echo -e "${GREEN}${BOLD}All checks passed!${NC} Run ${YELLOW}./run_monitor.sh${NC} to start."
else
    echo -e "${RED}${BOLD}$ERRORS check(s) failed.${NC} Fix the issues above and re-run ${YELLOW}./check_ready.sh${NC}"
fi

exit $ERRORS
