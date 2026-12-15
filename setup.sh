#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
NC='\033[0m'

pass()  { echo -e "  ${GREEN}✔${NC} $1"; }
fail()  { echo -e "  ${RED}✘${NC} $1"; }
info()  { echo -e "  ${YELLOW}→${NC} $1"; }
header(){ echo -e "\n${BOLD}$1${NC}"; }

# ── 1. Check prerequisites ──────────────────────────────────────────
header "Checking prerequisites..."

if command -v python3 &>/dev/null; then
    PY_VERSION=$(python3 --version 2>&1)
    pass "Python found: $PY_VERSION"
else
    fail "python3 not found. Install Python 3.10+ and try again."
    exit 1
fi

if command -v docker &>/dev/null; then
    pass "Docker found"
else
    fail "Docker not found. Install Docker Desktop and try again."
    exit 1
fi

if command -v docker compose &>/dev/null || command -v docker-compose &>/dev/null; then
    pass "Docker Compose found"
else
    fail "Docker Compose not found. It usually comes with Docker Desktop."
    exit 1
fi

if [[ "$(uname)" == "Darwin" ]]; then
    CHROME_PATH="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
else
    CHROME_PATH="$(command -v google-chrome-stable 2>/dev/null || command -v google-chrome 2>/dev/null || echo "")"
fi

if [[ -n "$CHROME_PATH" && (-x "$CHROME_PATH" || -f "$CHROME_PATH") ]]; then
    pass "Google Chrome found"
else
    fail "Google Chrome not found. Install Chrome and try again."
    exit 1
fi

# ── 2. Python virtual environment ───────────────────────────────────
header "Setting up Python virtual environment..."

if [[ -d ".venv" ]]; then
    VENV_PY_VERSION=$(.venv/bin/python3 --version 2>&1 || echo "broken")
    if .venv/bin/python3 -c "import pandas" &>/dev/null; then
        pass "Existing venv is healthy ($VENV_PY_VERSION)"
    else
        info "Venv exists but is broken or missing packages — recreating..."
        rm -rf .venv
        python3 -m venv .venv
        pass "Fresh venv created"
    fi
else
    python3 -m venv .venv
    pass "Venv created"
fi

info "Installing Python dependencies..."
.venv/bin/pip install --quiet --upgrade pip
if [[ "$(uname)" == "Linux" ]] && ! nvidia-smi &>/dev/null; then
    TORCH_REQUIREMENT="$(grep -m1 '^torch==' requirements.txt)"
    info "Installing CPU-only PyTorch ($TORCH_REQUIREMENT)..."
    .venv/bin/pip install --quiet --index-url https://download.pytorch.org/whl/cpu "$TORCH_REQUIREMENT"
fi
.venv/bin/pip install --quiet -r requirements.txt
.venv/bin/pip install --quiet -r api/requirements.txt
pass "All Python packages installed"

# Verify imports work
if .venv/bin/python3 -c "import pandas, selenium, yaml, sqlalchemy, pymysql, fastapi, uvicorn, pysentimiento, x_user_id_live_resolver" &>/dev/null; then
    pass "Python imports verified"
else
    fail "Some Python imports failed. Try: rm -rf .venv && ./setup.sh"
    exit 1
fi

# ── 3. MySQL + Adminer via Docker Compose ───────────────────────────
header "Starting MySQL + Adminer..."

if command -v docker compose &>/dev/null; then
    COMPOSE_CMD="docker compose"
else
    COMPOSE_CMD="docker-compose"
fi

$COMPOSE_CMD up -d

info "Waiting for MySQL to be ready..."
RETRIES=30
until docker exec x-scraper-v2-mysql mysqladmin ping -h localhost -uxuser -pxpass --silent &>/dev/null 2>&1; do
    RETRIES=$((RETRIES - 1))
    if [[ $RETRIES -le 0 ]]; then
        fail "MySQL did not become ready in time. Check: docker logs x-scraper-v2-mysql"
        exit 1
    fi
    sleep 2
done
pass "MySQL is ready (port 3306)"
pass "Adminer is ready (http://localhost:8080)"

# ── 4. Config file ──────────────────────────────────────────────────
header "Checking config..."

if [[ ! -f config/config.yaml ]]; then
    cp config/config.example.yaml config/config.yaml
    pass "Created config/config.yaml from example"
    info "Edit config/config.yaml to set your users and hashtags"
else
    pass "config/config.yaml already exists"
fi

if grep -q "example_user" config/config.yaml; then
    info "Config still has placeholder values (example_user) — edit before running!"
fi

info "Initializing database schema..."
.venv/bin/python3 - <<'PY'
from pathlib import Path

from api.migrations import run_pending_migrations
from src.config.config import load_config
from src.db.mysql_writer import MySQLWriter
from x_user_id_live_resolver.db import ensure_tables

config = load_config(Path("config/config.yaml"))
if config.db.enabled:
    writer = MySQLWriter(
        config.db.url,
        config.db.table_suffix,
        taxonomy_version=config.taxonomy_version,
        change_check_first_days=config.change_check_first_days,
    )
    ensure_tables(writer.engine, writer.table_suffix)
    run_pending_migrations(writer.engine, writer.table_suffix)
    writer.engine.dispose()
PY
pass "Database schema is ready"

# ── 5. Summary ──────────────────────────────────────────────────────
header "Setup complete! Next steps:"
echo ""
echo -e "  ${BOLD}1.${NC} Open Chrome with remote debugging:"
echo -e "     ${YELLOW}./start_chrome.sh${NC}"
echo ""
echo -e "  ${BOLD}2.${NC} Log in to X (Twitter) in the Chrome window that opens"
echo ""
echo -e "  ${BOLD}3.${NC} Start the dashboard:"
echo -e "     ${YELLOW}./start_dashboard.sh${NC}"
echo ""
echo -e "  ${BOLD}4.${NC} Open ${YELLOW}http://localhost:3000${NC} in your browser"
echo -e "     Configure users, hashtags, start the scraper, and view"
echo -e "     analytics — all from the dashboard UI."
echo ""
echo -e "  ${BOLD}Adminer (DB):${NC} ${YELLOW}http://localhost:8080${NC}"
echo -e "           (server: mysql, user: xuser, pass: xpass, db: x_scraper_live)"
echo ""
