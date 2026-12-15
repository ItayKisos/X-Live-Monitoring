#!/usr/bin/env bash
set -euo pipefail

PORT=9222
PROFILE_DIR="$HOME/chrome-selenium-profile"
VERSION_URL="http://127.0.0.1:$PORT/json/version"

# Detect Chrome path based on OS
if [[ "$(uname)" == "Darwin" ]]; then
    CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
else
    CHROME="$(command -v google-chrome-stable 2>/dev/null || command -v google-chrome 2>/dev/null || echo "")"
fi

if [[ -z "$CHROME" || (! -x "$CHROME" && ! -f "$CHROME") ]]; then
    echo "Error: Google Chrome not found."
    echo "  macOS  — install from https://google.com/chrome"
    echo "  Linux  — sudo apt install google-chrome-stable"
    exit 1
fi

# Check if Chrome is already running with remote debugging
if curl -s "$VERSION_URL" &>/dev/null; then
    if curl -s "$VERSION_URL" | grep -q "HeadlessChrome"; then
        echo "Headless Chrome is already running on port $PORT."
        echo "Stop it first so this script can open a visible browser window:"
        echo "  pkill -f 'chrome.*remote-debugging-port=$PORT'"
        exit 1
    fi

    echo "Chrome is already running with remote debugging on port $PORT."
    echo "If you need to restart it, close that Chrome window first."
    exit 0
fi

# Clear stale Chrome profile locks left behind by a crashed process
if [[ -L "$PROFILE_DIR/SingletonLock" ]]; then
    LOCK_TARGET="$(readlink "$PROFILE_DIR/SingletonLock")"
    LOCK_PID="${LOCK_TARGET##*-}"
    if [[ "$LOCK_PID" =~ ^[0-9]+$ ]] && ! ps -p "$LOCK_PID" &>/dev/null; then
        echo "Removing stale Chrome profile lock from PID $LOCK_PID..."
        rm -f \
            "$PROFILE_DIR/SingletonLock" \
            "$PROFILE_DIR/SingletonCookie" \
            "$PROFILE_DIR/SingletonSocket"
    fi
fi

echo "Starting Chrome with remote debugging on port $PORT..."
echo "Profile directory: $PROFILE_DIR"
echo ""
echo "  1. Log in to X (Twitter) in the Chrome window that opens"
echo "  2. Keep this Chrome window open while the monitor runs"
echo ""

"$CHROME" \
    --remote-debugging-port=$PORT \
    --user-data-dir="$PROFILE_DIR" \
    --disable-gpu \
    --disable-features=Translate \
    --new-window \
    https://x.com &

echo "Chrome started. Once you're logged in, run: ./run_monitor.sh"
