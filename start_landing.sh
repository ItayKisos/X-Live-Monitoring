#!/usr/bin/env bash
# Starts the landing page on port 3001 (separate from the main dashboard on :3000)
# Access the landing at: http://localhost:3001/landing

set -e
cd "$(dirname "$0")/dashboard"
npm run landing
