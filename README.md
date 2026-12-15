# Twitter (X) Monitor

A live monitoring system for X (Twitter) with a web dashboard. It attaches to your logged-in Chrome browser and can:

- Monitor user timelines and hashtag searches for new tweets.
- Snapshot user profile metadata (bio, followers, etc.) and detect changes.
- Detect tweet edits and deletions over time.
- Run VADER sentiment analysis on collected tweets.
- Compute per-user behavioral features for bot detection.

Everything is managed through the **dashboard UI** — configure users, hashtags, start/stop the scraper, view analytics, and run sentiment analysis all from your browser.

---

## 30-second tour

```bash
./setup.sh                # one-time: venv, deps, MySQL via Docker
./start_chrome.sh         # opens Chrome → log in to X, leave it open
./start_dashboard.sh      # starts ID worker + API (:8000) + dashboard (:3000)
open http://localhost:3000
```

From the dashboard:

1. **Settings** → add the users/hashtags you want to monitor.
2. **Dashboard** → hit *Start scraper*. Tweets appear in Live Logs within ~60 s.
3. **Analytics / Suspicious / Chameleons** → explore features over time.

---

## First-Time Setup

> **Prerequisites:** Python 3.10+, Google Chrome, Node.js 18+, Docker
>
> Supports both Linux and macOS.

```bash
# One-time setup: creates venv, installs all dependencies, starts MySQL
./setup.sh
```

Then open Chrome with remote debugging and log in to X:

```bash
./start_chrome.sh
```

Log in to your X (Twitter) account in the Chrome window that opens. Keep it open.

---

## Running the Project

```bash
./start_dashboard.sh
```

That's it. This single command:
1. Starts MySQL (if not already running).
2. Installs any missing Python/Node dependencies.
3. Launches the live X ID worker.
4. Launches the API backend (port 8000).
5. Launches the dashboard frontend (port 3000).

Open **http://localhost:3000** in your browser.

### What you can do from the dashboard

| Page | What it does |
|------|-------------|
| **Dashboard** | See setup status, start/stop the scraper, run quick tests |
| **Settings** | Configure monitored users, hashtags, and scraper settings |
| **Tweets** | Browse all collected tweets with search and filtering |
| **Profiles** | View profile snapshots and track changes over time |
| **Changes** | See detected tweet edits/deletions with diffs and links to X |
| **Analytics** | Time-filtered charts, cross-filtering, activity heatmaps, top hashtags, bot-detection metrics |
| **Analytics > Sentiment** | Score tweets with VADER, view sentiment over time, distribution, per-user breakdown |
| **Analytics > Features** | Compute and export (CSV/JSON) per-user behavioral features for bot detection |
| **Logs** | Live scraper log output |

### Access points

| Service   | URL                      |
|-----------|--------------------------|
| Dashboard | http://localhost:3000     |
| API docs  | http://localhost:8000/docs |
| Adminer   | http://localhost:8080     |

Press `Ctrl+C` in the launcher terminal to stop the ID worker, dashboard, and API.

For worker-only maintenance, run `python -m worker.run_x_id_worker --headless`
inside the activated `.venv`; `Ctrl+C` stops it after the current job. The database
lock prevents this command from creating a second active worker.

---

## Updating (after git pull)

After pulling new changes on your server/VM:

```bash
git pull
./start_dashboard.sh
```

The start script automatically installs any new dependencies before launching.

---

## Diagnostic Check

To verify everything is properly configured before running:

```bash
./check_ready.sh
```

---

## Scripts Reference

| Script | Purpose |
|--------|---------|
| `./setup.sh` | One-time setup: venv, deps, MySQL, config |
| `./start_chrome.sh` | Opens Chrome with remote debugging (macOS + Linux) |
| `./start_dashboard.sh` | Starts API + dashboard (installs deps if needed) |
| `./run_monitor.sh` | Starts the scraper from CLI (alternative to dashboard Start button) |
| `./check_ready.sh` | Diagnoses setup issues (venv, Chrome, MySQL, config) |

---

## How It Works

1. The scraper attaches to your logged-in Chrome session via remote debugging.
2. It polls user timelines and hashtag searches on a configurable interval (default 3 min).
3. New tweets are deduped and stored in CSV files and MySQL.
4. Scheduled post re-checks detect edits and deletions.
5. Profile snapshots are appended only when a field changes.
6. Sentiment analysis (VADER) scores tweets on demand from the Analytics page.

---

## MySQL Database

MySQL and Adminer are started automatically by `setup.sh` and `start_dashboard.sh` via Docker Compose.

**Adminer web UI:** http://localhost:8080
- Server: `mysql` | Username: `xuser` | Password: `xpass` | Database: `x_scraper_live`

Manual control:
```bash
docker compose up -d       # start
docker compose down        # stop
docker compose logs mysql  # view logs
```

### Tables

| Table | Content |
|-------|---------|
| `tweets_users_posts_live` | User timeline tweets |
| `tweets_hashtags_posts_live` | Hashtag search tweets |
| `post_changes_live` | Edit/deletion change log with diffs |
| `user_profiles_live` | Profile snapshots (bio, followers, etc.) |
| `user_features_live` | Computed per-user bot-detection features |
| `tweet_sentiment_live` | VADER sentiment scores per tweet |

Table names use the `table_suffix` from config (default: `live`).

---

## CSV Outputs

Default output directory is `data/raw/`.

| File | Content |
|------|---------|
| `data/raw/users/<username>/tweets.csv` | Per-user tweets |
| `data/raw/hashtags_monitor.csv` | Hashtag results |
| `data/raw/user_follows.csv` | Following lists |
| `data/raw/user_profiles.csv` | Profile snapshots |

Edit/deletion scheduling is persisted in the MySQL `post_check_schedule_<suffix>` table.

---

## Configuration

Configuration is managed through the **Settings** page in the dashboard. You can also edit `config/config.yaml` directly if needed:

```yaml
users:
  - elonmusk
profile_users:
  - elonmusk
hashtags:
  - breaking
output_dir: data/raw
chrome_debug_address: "127.0.0.1:9222"
monitor_interval_seconds: 180
db:
  enabled: true
  url: mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live
  table_suffix: live
```

---

## Dependencies

| File | Packages |
|------|----------|
| `requirements.txt` | `selenium`, `pandas`, `pyyaml`, `sqlalchemy`, `pymysql`, `pysentimiento`, `torch`, `sentence-transformers` |
| `api/requirements.txt` | `fastapi`, `uvicorn`, `pyyaml`, `sqlalchemy`, `pymysql` |
| `dashboard/package.json` | Next.js, React, Recharts, Tailwind CSS |

All dependencies are installed automatically by `./setup.sh` and `./start_dashboard.sh`.

---

## Testing

Backend:

```bash
source .venv/bin/activate
pytest                       # full suite
pytest tests/ api/tests/ -q  # just the fast parts (no ML deps needed)
```

Frontend:

```bash
cd dashboard
npm test                     # Vitest unit tests
npx tsc --noEmit             # type-check
npm run lint
```

CI runs the same checks on every push; see `.github/workflows/ci.yml`.

---

## Development environment

Optional but recommended:

```bash
# Python linting + formatting
pip install ruff==0.8.4 pre-commit==4.0.1
pre-commit install

# Node version pinned for the dashboard
cd dashboard && nvm use   # reads .nvmrc

# Production-style API run (no --reload, 2 workers)
X_ENV=prod ./start_dashboard.sh
```

Useful env vars:

| Variable       | Purpose                                        | Default                                   |
| -------------- | ---------------------------------------------- | ----------------------------------------- |
| `DATABASE_URL` | Override MySQL DSN                             | from `config.yaml`                        |
| `CORS_ORIGINS` | Comma-separated CORS allow-list for the API    | `http://localhost:3000,http://127.0.0.1:3000` |
| `X_API_KEY`    | When set, API routes require `X-API-Key`       | empty                                     |
| `X_ENV`        | `dev` (reload) or `prod` (workers)             | `dev`                                     |
| `ANALYZE`      | `true` during `npm run build` → bundle report  | unset                                     |

---

## Project layout

```
api/                 ← FastAPI backend (routers, services, migrations)
src/scraper/         ← scraper modules (change detection, metrics, runner)
dashboard/           ← Next.js 16 app (App Router, TanStack Query, Tailwind v4)
config/              ← config.yaml (gitignored) + config.example.yaml
tests/, api/tests/   ← pytest
dashboard/test/      ← Vitest + RTL
paper/               ← methodology docs, reproducibility packet (see paper/README.md)
```

Architectural docs:

- `api/README.md` — router / service layout, env vars, migrations.
- `dashboard/AGENTS.md` / `CLAUDE.md` — frontend conventions.
- `AGENTS.md` — project-wide agent/contributor guide.
- `paper/methodology/` — signal weights rationale, labeling protocol,
  taxonomy versioning, multilingual sentiment plan.

---

## Notes

- Keep the Chrome window (with remote debugging) open while the scraper runs.
- Edit/deletion tracking requires `db.enabled: true` in config.
- Stop everything with `Ctrl+C`.
