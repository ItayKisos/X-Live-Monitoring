#!/usr/bin/env bash
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BOLD='\033[1m'
NC='\033[0m'

API_PID=""
DASH_PID=""
ID_WORKER_PID=""

# Portable port-killer: works on macOS (no fuser) and Linux.
# Prefers lsof, falls back to fuser if available.
_pids_on_port() {
    local port=$1
    if command -v lsof >/dev/null 2>&1; then
        lsof -ti tcp:"$port" 2>/dev/null || true
    elif command -v fuser >/dev/null 2>&1; then
        fuser "$port/tcp" 2>/dev/null | tr -s ' ' '\n' | grep -E '^[0-9]+$' || true
    fi
}

kill_port() {
    local port=$1
    local pids
    pids=$(_pids_on_port "$port")
    if [[ -n "$pids" ]]; then
        echo -e "${YELLOW}Killing existing process on port $port (PIDs: $(echo $pids | tr '\n' ' '))${NC}"
        echo "$pids" | xargs kill 2>/dev/null || true
        sleep 1
        pids=$(_pids_on_port "$port")
        if [[ -n "$pids" ]]; then
            echo "$pids" | xargs kill -9 2>/dev/null || true
            sleep 1
        fi
    fi
}

cleanup() {
    echo ""
    echo -e "${YELLOW}Shutting down...${NC}"
    [[ -n "$DASH_PID" ]] && kill "$DASH_PID" 2>/dev/null
    [[ -n "$API_PID" ]]  && kill "$API_PID"  2>/dev/null
    [[ -n "$ID_WORKER_PID" ]] && kill "$ID_WORKER_PID" 2>/dev/null
    kill_port 8000
    kill_port 3000
    wait 2>/dev/null
    echo "Done."
    exit 0
}
trap cleanup INT TERM EXIT

echo -e "${BOLD}Starting X Monitor Dashboard${NC}"
echo ""

# Check venv
if [[ ! -d ".venv" ]]; then
    echo "Error: No venv found. Run ./setup.sh first."
    exit 1
fi

source .venv/bin/activate

# Check MySQL
if ! docker exec x-scraper-v2-mysql mysqladmin ping -h localhost -uxuser -pxpass --silent &>/dev/null 2>&1; then
    echo -e "${YELLOW}Starting MySQL...${NC}"
    if command -v docker compose &>/dev/null; then
        docker compose up -d mysql
    else
        docker-compose up -d mysql
    fi
    sleep 5
fi

# Check Adminer
if ! curl -s --max-time 2 http://127.0.0.1:8080 &>/dev/null; then
    echo -e "${YELLOW}Starting Adminer...${NC}"
    if command -v docker compose &>/dev/null; then
        docker compose up -d adminer
    else
        docker-compose up -d adminer
    fi
fi

# Install all Python deps if needed
if ! python -c "import uvicorn, fastapi, pysentimiento" &>/dev/null; then
    echo -e "${YELLOW}Installing Python dependencies...${NC}"
    pip install -r requirements.txt
    pip install -r api/requirements.txt
fi

# Install dashboard deps if needed
if [[ ! -d "dashboard/node_modules" ]]; then
    echo -e "${YELLOW}Installing dashboard dependencies...${NC}"
    (cd dashboard && npm install)
fi

# ── Free ports before starting ──────────────────────────────────────────
kill_port 8000
kill_port 3000

# ── Start API with auto-restart ─────────────────────────────────────────
# X_ENV=dev (default) → uvicorn --reload for hot reloads
# X_ENV=prod          → no reload, 2 workers (suitable for VM deployment)
X_ENV="${X_ENV:-dev}"

start_api() {
    while true; do
        echo -e "${GREEN}Starting API server on http://localhost:8000 (X_ENV=$X_ENV)${NC}"
        if [[ "$X_ENV" == "prod" ]]; then
            python -m uvicorn api.main:app --host 0.0.0.0 --port 8000 --workers 2
        else
            python -m uvicorn api.main:app --host 0.0.0.0 --port 8000 --reload --reload-dir api --reload-dir src --reload-dir config
        fi
        EXIT_CODE=$?
        echo -e "${RED}API exited with code $EXIT_CODE — restarting in 3s...${NC}"
        kill_port 8000
        sleep 3
    done
}

# ── Start live X ID worker with auto-restart ────────────────────────────
mkdir -p logs
start_id_worker() {
    local worker_child=""
    trap '[[ -n "$worker_child" ]] && kill "$worker_child" 2>/dev/null; wait "$worker_child" 2>/dev/null; exit 0' TERM INT
    while true; do
        python -m worker.run_x_id_worker --headless >> logs/x_id_worker.log 2>&1 &
        worker_child=$!
        wait "$worker_child"
        EXIT_CODE=$?
        worker_child=""
        echo -e "${RED}X ID worker exited with code $EXIT_CODE — restarting in 3s...${NC}"
        sleep 3
    done
}

start_id_worker &
ID_WORKER_PID=$!

start_api &
API_PID=$!

# ── Start dashboard ─────────────────────────────────────────────────────
echo -e "${GREEN}Starting dashboard on http://localhost:3000${NC}"

(cd dashboard && npm run dev -- -p 3000) &
DASH_PID=$!

echo ""
echo -e "  ${BOLD}Dashboard:${NC}   ${YELLOW}http://localhost:3000${NC}"
echo -e "  ${BOLD}API:${NC}         ${YELLOW}http://localhost:8000/docs${NC}"
echo -e "  ${BOLD}ID worker:${NC}   ${GREEN}running${NC} (logs/x_id_worker.log)"
echo -e "  ${BOLD}Adminer:${NC}     ${YELLOW}http://localhost:8080${NC}"
echo ""
echo "Press Ctrl+C to stop all services"

wait $API_PID $DASH_PID $ID_WORKER_PID
