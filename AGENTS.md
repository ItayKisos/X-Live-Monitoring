# AGENTS.md — X (Twitter) Live Monitoring System

## Project Overview

Academic research tool for bot detection on X (Twitter). Continuously monitors ~117 core user accounts + auto-discovered users, and 48 hashtags (45 base + 3 Hebrew) across 5 research domains (Politics, Sports, Technology, Health, Economy), collecting tweets, profile metadata, edits/deletions, sentiment scores, comment sentiment, behavioral features, network edges, and identity-change events. Includes an 18-signal composite bot-detection scoring system, coordinated campaign detection, chameleon identity tracking, and an interaction network graph.

Built for peer-reviewed academic paper — all methodology decisions (hashtag taxonomy, user-domain classification rules, bot-scoring weights) must be defensible.

## Architecture

```
Chrome (logged into X, remote debugging :9222)
  └─ Selenium attaches (multi-tab pool, adaptive scheduling)
Scraper (Python, every 3 min)
  └─ Writes to MySQL + CSV
  └─ Detects edits/deletions, classifies artifacts
  └─ Scrapes comments from tweet detail pages (comments_json)
  └─ Distinguishes replies vs quote_tweets in comment extraction
  └─ Emits per-cycle metrics to scraper_metrics_<suffix>
FastAPI backend (:8000)
  └─ Reads MySQL, serves REST API (~88 endpoints + 6 routers)
  └─ Computes bot-detection signals, sentiment, features
  └─ Computes chameleon events, coordination groups, network edges
  └─ Campaign detection (duplicate comments across accounts)
  └─ Optional Sentry / Prometheus / JSON-logging observability
Next.js dashboard (:3000)
  └─ Consumes API, renders analytics + bot detection
  └─ User lookup dossiers, network graph, chameleon tracking
  └─ Data quality dashboard, live cycle overlay, command palette
```

## Tech Stack

| Layer | Technology | Version |
|-------|-----------|---------|
| Scraper | Python, Selenium | 3.10+ |
| Database | MySQL 8 (Docker) | via SQLAlchemy + PyMySQL |
| API | FastAPI, Uvicorn | Python |
| API Routers | `api/routers/{network,candidates,quality,jobs,metrics,health}.py` | Mounted under `/api/*` |
| Frontend | Next.js, React, Tailwind CSS, Recharts | Next 16, React 19 |
| Frontend State | TanStack Query (`query-provider.tsx`) + React context | |
| Sentiment | pysentimiento (English sentiment/emotion/hate) + googletrans fallback for non-Latin scripts | Multilingual via translation; native XLM-R path in `tweet_sentiment_alt_<suffix>` for paper agreement analysis |
| Identity NLP | sentence-transformers (`all-MiniLM-L6-v2`), googletrans | For chameleon bio similarity |
| Network Viz | react-force-graph-2d | Force-directed graph |
| Architecture Viz | React Flow | System architecture diagram |
| Icons | lucide-react | |

## Directory Structure

```
├── main.py                       # Scraper orchestrator (~2,600 lines)
├── api/
│   ├── main.py                   # FastAPI backend (~8,800 lines, ~88 endpoints)
│   ├── db.py                     # Engine, suffix, _safe_value, _table, _check_sql_param
│   ├── deps.py                   # Rate limiting + API key dependencies
│   ├── observability.py          # Sentry/Prometheus/JSON logging setup
│   ├── caching.py                # Response caching helpers
│   ├── resilience.py             # Retry/circuit-breaker helpers
│   ├── constants.py              # Shared constants
│   ├── Dockerfile                # API container
│   ├── README.md
│   ├── routers/
│   │   ├── network.py            # Network graph endpoints (/api/network)
│   │   ├── candidates.py         # Hashtag-discovered candidate users (/api/candidates)
│   │   ├── quality.py            # Data-quality endpoints (/api/quality)
│   │   ├── jobs.py               # Background job control (/api/jobs)
│   │   ├── metrics.py            # Scraper cycle metrics (/api/metrics)
│   │   └── health.py             # Health probes (/api/health)
│   ├── services/
│   │   ├── suspicious_signals.py # SIGNAL_WEIGHTS, severity_for, bot_score_and_tier
│   │   ├── promotion.py          # Promotion ledger logic shared with scripts/
│   │   └── jobs.py               # Background job runner
│   ├── helpers/
│   │   ├── sql.py                # union_tweets, union_tweets_user, union_tweets_cte (user-wins dedup)
│   │   ├── filters.py            # Date/domain/source/user filter builders
│   │   └── pagination.py         # Pagination helpers
│   ├── migrations/
│   │   ├── 001_performance_indexes.py
│   │   ├── 002_drop_discovery_targets.py
│   │   ├── 003_add_label_rounds.py
│   │   ├── 004_add_sentiment_alt.py
│   │   ├── 005_add_taxonomy_version.py
│   │   └── 006_add_raw_features_and_promotion_ledger.py
│   └── tests/
│       ├── test_endpoints.py, test_health.py, test_deps.py
│       ├── test_sql_helpers.py, test_sql_injection.py, test_union_helpers.py
│       ├── test_suspicious_signals.py, test_suspicious_ablation.py
│       └── conftest.py
├── src/
│   ├── scraper/
│   │   ├── tweet_scraper.py      # Selenium tweet scraping (SearchScrapper)
│   │   ├── user_scraper.py       # Profile scraping (UserProfileScraper)
│   │   ├── change_detection.py   # Single source of truth: artifact classifiers + edit normalization
│   │   ├── failure_classifier.py # ScrapeOutcome classifier (rate-limited, login-required, etc.)
│   │   ├── adaptive_schedule.py  # Demote-on-failure subject scheduler
│   │   ├── metrics.py            # CycleMetrics + scraper_metrics table writer
│   │   └── models.py             # Tweet, UserDetail, UserProfile, ScrapeOutcome
│   ├── driver/
│   │   └── webdriver_setup.py    # Chrome remote debugging attachment
│   ├── db/
│   │   └── mysql_writer.py       # SQLAlchemy table definitions + upsert logic
│   ├── nlp/
│   │   ├── sentiment.py          # pysentimiento + googletrans fallback; comment sentiment
│   │   ├── sentiment_xlmr.py     # cardiffnlp/twitter-xlm-roberta-base-sentiment (paper alt track)
│   │   └── identity_classifier.py # Chameleon detection (translation, roles, similarity)
│   ├── features/
│   │   └── feature_extractor.py  # Dual EAV writer (rate + raw tables)
│   ├── config/config.py          # YAML config reader
│   └── logging_utils/logger.py
├── config/config.yaml            # Central config (users, hashtags, taxonomy, settings)
├── dashboard/                    # Next.js frontend
│   ├── app/                      # App Router pages
│   │   ├── page.tsx              # Home dashboard (health, DB stats, scraper controls)
│   │   ├── tweets/page.tsx       # Tweets: Feed tab + Threads & Replies tab
│   │   ├── profiles/page.tsx     # Profile snapshots browser
│   │   ├── user/
│   │   │   ├── page.tsx          # User Lookup hub
│   │   │   └── [username]/page.tsx # Per-user dossier
│   │   ├── changes/page.tsx      # Edit/deletion detection with artifact hiding
│   │   ├── analytics/
│   │   │   ├── page.tsx          # Analytics multi-tab (Overview, Sentiment, Comments, Methodology)
│   │   │   ├── _components/      # Internal analytics sub-components
│   │   │   ├── comments/         # Comment analytics drill-down
│   │   │   ├── deep-dive/        # Deep-dive analytics views
│   │   │   ├── sentiment/        # Sentiment analytics page
│   │   │   ├── profile-history/page.tsx # Per-user follower/following timeseries
│   │   │   └── features/page.tsx # Bot-detection feature pivot table
│   │   ├── suspicious/page.tsx   # Bot Detection tab + Coordinated Activity tab
│   │   ├── chameleons/page.tsx   # Chameleon identity-change detection
│   │   ├── network/page.tsx      # Force-directed interaction graph
│   │   ├── architecture/page.tsx # System architecture diagram (React Flow)
│   │   ├── quality/page.tsx      # Data-quality dashboard
│   │   ├── landing/page.tsx      # Landing/marketing page
│   │   ├── settings/page.tsx     # Config editor, labels, DB tools
│   │   ├── logs/page.tsx         # Scraper log viewer
│   │   ├── layout.tsx, loading.tsx, error.tsx, globals.css
│   ├── components/               # Shared React components (~35 files, see table below)
│   └── lib/
│       ├── api.ts                # Typed API client
│       ├── utils.ts              # Shared utilities
│       └── user-labels-context.tsx # React context for user labels
├── scripts/
│   ├── promote_candidates.py     # Promote top-scoring candidates into config.users
│   ├── rescore_sentiment.py      # Run XLM-R alt model offline
│   ├── snapshot_features.py + .sh # Dump ML tables → SQLite
│   ├── snapshot_schema.sh        # Schema-only dump
│   ├── make_paper_fixture.py     # Paper-ready fixtures
│   ├── generate_project_poster.py
│   ├── run_once.py               # Single-cycle scraper run
│   ├── data_quality/             # Quality-audit scripts
│   └── perf/                     # Performance benchmarks
├── notebooks/
│   ├── candidate_clustering.ipynb # 12-cell K-Means + HDBSCAN pipeline
│   ├── requirements.txt          # Pinned notebook deps
│   ├── models/                   # Saved joblib artifacts
│   └── README.md
├── paper/                        # Methodology docs + paper bundles
├── tests/                        # Scraper-side pytest suite
│   ├── test_change_classification.py, test_change_detection.py
│   ├── test_core.py, test_scrape_outcomes.py
│   ├── conftest.py, fixtures/
├── docker-compose.yml            # MySQL + Adminer containers
├── pyproject.toml                # pytest/ruff/mypy config
├── requirements.txt
├── .pre-commit-config.yaml, .github/  # CI integration
├── start_dashboard.sh            # Starts API (:8000) + dashboard (:3000)
├── start_chrome.sh               # Chrome with remote debugging on :9222
├── setup.sh                      # One-time setup
├── run_monitor.sh                # Start scraper in background
├── check_ready.sh                # Verify all services are running
├── scraper.service               # systemd unit for production VM
├── data/raw/                     # CSV output directory
├── data/snapshots/               # SQLite ML snapshots
├── logs/                         # Scraper log files
├── .venv/                        # Scraper/API venv
└── .venv-notebooks/              # Isolated notebook venv (don't disrupt scraper)
```

Auxiliary directories: `claudecode-poster/`, `GPT-poster/`, `worker/`, `db/`, `output/`, `screenshots/`, `review-screenshots/`, `tmp/`. A `db_dump.sql` (~45 MB) is also checked in.

## Database

MySQL 8 via Docker. Connection: `mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live`

All table names are suffixed with `_live` (configurable via `config.yaml → db.table_suffix`).

| Table | Content |
|-------|---------|
| `tweets_users_posts_live` | Tweets from user timelines. PK: `id` (BigInteger). Has `hashtags` JSON column, `comments_json` JSON (array of `{id, author, text, timestamp, url, type}` objects). |
| `tweets_hashtags_posts_live` | Tweets from hashtag searches. Has `target` column (the hashtag searched). Same schema as user-posts; `comments_json` typically empty. |
| `post_changes_live` | Detected edits/deletions. Columns include `tweet_id`, `username`, `target`, `source`, `change_type`, `previous_text`, `current_text`, `diff_text`, `explanation`, `edit_distance`, `edit_distance_normalized`, `change_significance`, `change_category`, `notes`, `verified`, `link_status`, `detected_at`. |
| `user_profiles_live` | Profile snapshots appended on change. Columns: `username`, `full_name`, `bio`, `followers`, `following`, `location`, `website`, `verified`, `profile_image_url`, `banner_url`, `total_posts`, `account_created_at`, `username_changes_count`, `last_username_change`, `created_at`. |
| `user_features_live` | EAV table (rate features + mirrored counts): `username`, `feature_name`, `value`, `computed_at`, `taxonomy_version`. |
| `user_features_raw_live` | EAV table (counts/totals/whole-account magnitudes only). Used for K-Means / distance-based clustering. Stamped with `taxonomy_version`. |
| `tweet_sentiment_live` | pysentimiento scores (via translation fallback): `compound_score`, `positive`, `negative`, `neutral`, `label`, `model_used`, `translated_text`, `source_lang`, all 7 emotions, `dominant_emotion`, `hateful`, `targeted`, `aggressive`, `is_hateful`, `taxonomy_version`. |
| `tweet_sentiment_alt_live` | Alt-model sentiment for paper agreement analysis. PK `(tweet_id, model_used)`. Columns: `model_version`, `compound_score`, `label`, `scored_at`. Populated by `scripts/rescore_sentiment.py`. |
| `comment_sentiment_live` | Sentiment scores for individual comments extracted from `comments_json`. Same emotion/hate schema as tweet_sentiment. Joined via comment_id. |
| `coordination_groups_live` | Pre-computed coordination groups. Columns: `group_type` (temporal/amplification), `members`, `member_count`, `evidence`, `coordination_score`, `severity`, `description`, `sample_tweet_ids`, `computed_at`. |
| `chameleon_events_live` | Identity-change events. Columns: snapshot IDs, old/new bio + role, `bio_similarity`, `bio_distance`, change flags (role/name/location/website/image/banner), `chameleon_score`, `severity`, `detected_at`, snapshot dates. |
| `network_edges_live` | Interaction edges. Columns: `source_user`, `target_user`, `edge_type` (mention/reply/retweet), `weight`, `sample_tweet_ids` JSON, `computed_at`. |
| `user_labels_live` | Research labels: `username` (unique), `label` (bot/suspect/influencer/etc.), `updated_at`. |
| `label_categories_live` | Custom label categories for user classification. |
| `label_rounds_live` | Inter-annotator-agreement label rounds (migration 003). |
| `promoted_candidates_live` | Promotion ledger for hashtag-discovered users. Statuses: `pending`, `partial`, `complete`. Updated by `FeatureExtractor._update_promotion_ledger`. |
| `scraper_metrics_live` | Per-cycle scraper metrics (`CycleMetrics`): start/end, durations, outcome counters, error tallies. Written by `src/scraper/metrics.py:write_cycle`. |
| `schema_versions_live` | Migration tracking table. |

### Critical: BigInteger Tweet IDs

Tweet IDs are 64-bit integers that exceed JavaScript's `Number.MAX_SAFE_INTEGER` (2^53 - 1). The API uses `_safe_value()` (in `api/db.py`) to convert them to strings before sending to the frontend. Always handle tweet IDs as strings in frontend code and ensure any new API response that includes tweet IDs applies this conversion.

### Two Tweet Tables — Deduplication Pattern

The same tweet can appear in both `tweets_users_posts` (from a user's timeline) and `tweets_hashtags_posts` (from a hashtag search). When querying across both tables, use the consolidated helpers in `api/helpers/sql.py`:

- `union_tweets(suffix, cols)` — `NOT EXISTS` form; user-table rows kept in full, hashtag rows added only if their id is absent from the user table.
- `union_tweets_user(suffix, cols)` — same idea, but selects from the user table side first (used when the caller needs the user-table copy explicitly).
- `union_tweets_cte(suffix, cols)` — CTE form using `MIN(_source)` for tie-breaking. Since `'hashtag' > 'user'` lexicographically, `MIN` picks the user-table row.

**Canonical tie-break rule**: when a tweet exists in both tables, the **user-table** copy wins. Do NOT mix this with `MAX(_src)` in new code; all three helpers above enforce user-wins. Inside `api/main.py`, suspicious-signal queries use a local closure `_union_tweets(cols)` that wraps `union_tweets_helper` bound to the current suffix.

Do NOT use plain `UNION ALL` without deduplication — it inflates counts and creates false positives in signals like content repetition.

### comments_json Format

The `comments_json` column on tweet rows stores a JSON array of scraped comments:
```json
[{"id": "...", "author": "username", "text": "...", "timestamp": "...", "url": "https://x.com/user/status/...", "type": "reply|quote_tweet"}]
```

- `type` field distinguishes replies from quote tweets. Legacy data (pre-April 2026) may have `type: null`, which defaults to `"reply"` in queries.
- The scraper's `_JS_EXTRACT_COMMENTS` skips text inside quote-tweet containers to avoid extracting quoted tweet body as comment text.
- Campaign and signal queries filter out `quote_tweet` type via `COALESCE(jt.comment_type, 'reply') != 'quote_tweet'`.

## Backend Conventions (api/)

### Layout

`api/main.py` holds most endpoints (~88). Cross-cutting code is split into modules to avoid circular imports and keep `main.py` navigable:

- `api/db.py` — engine, suffix, table reflection, `_safe_value`, `_check_sql_param`, `_reset_engine`. `main.py` re-exports these.
- `api/helpers/sql.py` — `union_tweets`, `union_tweets_user`, `union_tweets_cte` (user-wins dedup).
- `api/helpers/filters.py` — date/domain/source/user filter builders.
- `api/helpers/pagination.py` — `_paginated_query` and friends.
- `api/services/suspicious_signals.py` — `SIGNAL_WEIGHTS` (18 entries), `SIGNAL_SEVERITIES`, `severity_for()`, `bot_score_and_tier()`. `main.py` imports `SIGNAL_WEIGHTS` as `_SIGNAL_WEIGHTS`.
- `api/services/promotion.py` — promotion ledger logic shared with `scripts/promote_candidates.py`.
- `api/services/jobs.py` — background-job runner used by `/api/jobs`.
- `api/observability.py` — `setup_observability()` configures Sentry/Prometheus/JSON logging based on env.
- `api/deps.py` — FastAPI dependencies for rate limiting and (optional) API-key auth.
- `api/caching.py`, `api/resilience.py`, `api/constants.py` — supporting utilities.
- `src/scraper/change_detection.py` — single source of truth for artifact classifiers (`_classify_change_category`, `_is_capture_artifact`, `_is_translation_artifact_api`, `_is_truncation_artifact`). Imported by both scraper and API.

### Mounted Routers

| Prefix | File | Endpoints |
|--------|------|-----------|
| `/api/network` | `api/routers/network.py` | `POST /compute`, `GET /graph`, `GET /stats`, `GET /user/{username}` |
| `/api/candidates` | `api/routers/candidates.py` | Hashtag-discovered user candidates with scoring |
| `/api/quality` | `api/routers/quality.py` | Data-quality metrics powering the `/quality` page |
| `/api/jobs` | `api/routers/jobs.py` | Background job control (start/status/cancel) |
| `/api/metrics` | `api/routers/metrics.py` | Per-cycle scraper metrics from `scraper_metrics_<suffix>` |
| `/api/health` | `api/routers/health.py` | Health probes |

### API Endpoints (in `api/main.py`)

**Data access:**
- `GET /api/tweets` — Paginated combined tweet list with filters
- `GET /api/tweets/by-date` — Tweet counts by date
- `GET /api/tweets/{tweet_id}` — Single tweet
- `GET /api/profiles` — Paginated profile snapshots
- `GET /api/profiles/latest` — Latest profile per user with domain/label filters
- `GET /api/changes` — Edit/deletion records (supports `hide_url_artifacts`, `hide_translations`)
- `GET /api/changes/summary` — Total/edited/deleted counts
- `GET /api/changes/stats` — Mini dashboard statistics
- `GET /api/changes/timeline` — Changes over time
- `GET /api/changes/targets` — Distinct change targets
- `GET /api/changes/by-date` — Change counts by date
- `PATCH /api/changes/{change_id}/notes` — Update change notes
- `GET /api/logs` — Scraper log lines
- `GET /api/logs/stream` — SSE log stream

**Threads & comments:**
- `GET /api/threads/hot` — Top tweets by reply activity with expanded comments
- `GET /api/threads/reply-patterns` — Reply analytics (most replied to, top repliers, heatmap, reply pairs)
- `GET /api/analytics/comments` — Comment analytics: totals, per day, top commenters, sentiment/emotion/hate
- `GET /api/comments/by-date` — Drill-down listing of individual comments
- `POST /api/sentiment/compute-comments` — Batch compute comment sentiment scores

**Analytics:**
- `GET /api/analytics/overview` — Aggregate metrics with optional comparison
- `GET /api/analytics/engagement` — Engagement metrics over time
- `GET /api/analytics/sentiment` — Sentiment time series + distributions
- `GET /api/analytics/activity-heatmap` — Hour×day heatmap data
- `GET /api/analytics/profile-history` — Per-user follower/following over time
- `GET /api/analytics/features` — Computed bot-detection features (EAV pivot)
- `GET /api/analytics/follower-growth` — Follower growth charts
- `GET /api/analytics/hashtag-overlap` — Co-occurrence matrix
- `GET /api/hashtag-taxonomy` — Domain→hashtag taxonomy tree
- `GET /api/user-domains` — Per-user domain classification

**Bot detection & coordination:**
- `GET /api/suspicious` — 18-signal bot detection with composite scoring (supports `drop_signal=` for ablation studies)
- `GET /api/suspicious/tweets` — Sample tweets for flagged users (supports `signal=` filter)
- `GET /api/suspicious/campaigns` — Coordinated comment campaign detection
- `GET /api/suspicious/coordination` — Pre-computed temporal/amplification coordination groups
- `POST /api/suspicious/coordination/compute` — Recompute coordination groups

**User lookup:**
- `GET /api/user/{username}/summary` — Full user dossier (profile, tweets, sentiment, bot score, domains, engagement)
- `GET /api/user/{username}/bot-signals` — Per-user bot signals
- `GET /api/db/search-users` — Search users by username prefix

**Chameleons:**
- `POST /api/chameleons/compute` — Detect identity changes from profile snapshots
- `GET /api/chameleons` — All chameleon events
- `GET /api/chameleons/summary` — Summary stats
- `GET /api/chameleons/user/{username}` — Events for a specific user
- `GET /api/chameleons/histogram` — Distribution of change scores
- `GET /api/chameleons/timeline` — Events over time
- `GET /api/chameleons/leaderboard` — Most-changed users
- `GET /api/chameleons/stability` — Stability metrics per user
- `GET /api/chameleons/user/{username}/context` — User context for chameleon events
- `GET /api/export/chameleons` — Export chameleon data

**Config & control:**
- `GET /api/config` — Raw YAML config
- `GET /api/config/structured` — Parsed config sections
- `PUT /api/config` — Save raw config
- `PUT /api/config/structured` — Save structured config sections
- `GET /api/scraper/status` — Scraper running state
- `POST /api/scraper/start` / `POST /api/scraper/stop` / `POST /api/scraper/quick-test`
- `POST /api/chrome/start` — Launch Chrome
- `POST /api/setup/mysql` — Initialize MySQL
- `POST /api/setup/start-all` — Start Chrome + scraper

**Data management:**
- `GET /api/db/stats` — Row counts per table
- `GET /api/db/usernames` — Distinct usernames from tweets
- `GET /api/db/profile-usernames` — Distinct usernames from profiles
- `POST /api/db/clean` — Truncate all tables
- `POST /api/features/compute` — Run feature extraction
- `POST /api/sentiment/compute` — Run sentiment analysis
- `POST /api/changes/reclassify-categories` — Re-classify change categories
- `POST /api/changes/validate` — Validate changes against live X
- `POST /api/changes/verify-live` — Verify links are still live on X
- `POST /api/changes/backfill-distance` — Backfill edit distance
- `POST /api/changes/cleanup-truncations` — Remove truncation artifacts
- `POST /api/changes/cleanup-false-positives` — Remove false positive changes

**User labels:**
- `GET /api/user-labels` — All labels
- `PUT /api/user-labels` — Batch upsert labels
- `PUT /api/user-labels/{username}` / `DELETE /api/user-labels/{username}`
- `POST /api/user-labels/auto-assign` — Auto-assign labels from config
- `GET /api/label-categories` / `POST /api/label-categories` / `DELETE /api/label-categories/{value}`

**Methodology, IAA, paper bundles:**
- Endpoints for methodology metadata, inter-annotator-agreement rounds (backed by `label_rounds_live`), and paper-fixture bundle generation are exposed in `api/main.py`. The frontend surfaces these via the IAA widget and methodology panels.

**Export:**
- `GET /api/export/tweets` / `GET /api/export/profiles` / `GET /api/export/changes` / `GET /api/export/chameleons` — CSV/JSON exports.

### Table access pattern

```python
from api.db import _get_engine, _get_suffix
from api.helpers.sql import union_tweets

suffix = _get_suffix()  # reads from config, default "live"
tweets_tbl = f"tweets_users_posts_{suffix}"
union_sql = union_tweets(suffix, "id, username, posted_at")
# Then use raw SQL via sqlalchemy text()
conn.execute(text(f"SELECT ... FROM ({union_sql}) u WHERE ..."))
```

### Filter system

All analytics endpoints accept 7 filter parameters: `date_from`, `date_to`, `username`, `hashtag`, `domain`, `taxonomy_level`, `source`.

Filter helpers live in `api/helpers/filters.py`:
- `_date_clause(col, dt_from, dt_to)` — returns a WHERE clause for date range
- `_domain_to_filters(domain, level)` — returns `(json_filter, target_filter)` tuple for the two tweet tables
- `user_filter` — ` AND username = '...'`
- `ht_filter_json` — `JSON_CONTAINS(LOWER(hashtags), ...)` for `tweets_users_posts`
- `ht_filter` — `AND target = '...'` or `LOWER(target) IN (...)` for `tweets_hashtags_posts`
- `source` — controls which tables to query: `"users"` = only user-posts, `"hashtags"` = only hashtag-posts

When adding new analytics queries, always apply ALL relevant filters. The two tweet tables have different filter syntax:
- **tweets_users_posts**: `JSON_CONTAINS(LOWER(hashtags), ...)`
- **tweets_hashtags_posts**: `target = '...'` or `LOWER(target) IN (...)`

### Hashtag Taxonomy

Defined in `config.yaml → hashtag_taxonomy`. Five domains, each with 3 levels (domain, topic, entity), each with 3 hashtags = 45 total. Politics also has a `hebrew` level (3 Israeli-specific hashtags), bringing the flat `hashtags:` list to 48.

### User-Domain Classification Rules

A user belongs to a domain when ANY of:
- >= 5 tweets contain domain hashtags
- >= 2 distinct hashtags from the domain are used
- >= 20% of the user's tweets reference the domain

User types: Domain User (broad hashtags), Topic User (sub-themes), Trend User (entities), Multi-Domain (2+ domains), Chameleon (3+ domains).

## Scraper (main.py + src/scraper/)

The scraper entry point is `run_monitor()` in `main.py`. Key components:

- **`TabPool`** (in `main.py`) — multi-tab Chrome dispatcher; controlled by `parallel_tabs` in `config.yaml` (default 3).
- **`AdaptiveSchedule`** (`src/scraper/adaptive_schedule.py`) — demote-on-failure scheduler. Subjects with repeated `RATE_LIMITED`/`DOM_CHANGED`/`NETWORK_ERROR` outcomes are skipped for up to `max_skip` cycles (default 8) after `demote_threshold` failures (default 2).
- **`ScrapeOutcome` enum** (`src/scraper/models.py`) — `SUCCESS`, `RATE_LIMITED`, `DOM_CHANGED`, `LOGIN_REQUIRED`, `NETWORK_ERROR`, `UNKNOWN`. Set on each scraper instance via `self._last_outcome`. Classified by `failure_classifier.classify_failure`.
- **`CycleMetrics`** (`src/scraper/metrics.py`) — every cycle writes one row to `scraper_metrics_<suffix>`: durations, per-subject outcome counts, error tallies. Surfaced by `/api/metrics` and the `scraper-metrics-card.tsx` component.

### Cycle loop

1. Acquire `data/scraper.pid` lockfile (`_acquire_pidfile`).
2. Init DB writer + ensure `scraper_metrics` table.
3. Kill zombie chromedrivers, ensure Chrome is on `127.0.0.1:9222`, close excess tabs.
4. Construct `WebDriver` + `SearchScrapper` + `UserProfileScraper` with retries (`_hard_reset_chrome` between failures).
5. Load known tweet IDs from CSVs and last profile snapshots.
6. Init `TabPool` (if `parallel_tabs > 1`) and `AdaptiveSchedule`.
7. Loop every `monitor_interval_seconds` (default 180s):
   - Cycle deadline = `cycle_start + CYCLE_TIMEOUT_SECONDS` (45 min).
   - Health-check WebDriver; recover via `_recover_driver` if dead.
   - For each user: `_poll_user_timeline` → `_poll_user_reposts`.
   - For each hashtag: `_poll_hashtags`.
   - For profile users: batched `_scrape_profiles_batch` exploiting `TabPool.dispatch`.
   - `_run_post_checks` revisits existing tweets for edits/deletions (rolling re-verification at days 1/7/30, controlled by `change_check_*_days`).
   - React to `ScrapeOutcome`: `RATE_LIMITED` aborts cycle, `LOGIN_REQUIRED` is critical.
   - Write `CycleMetrics` row.
   - Periodically restart Chrome (every `CHROME_RESTART_INTERVAL`, 6h).

### Scraper components

**`SearchScrapper`** (`src/scraper/tweet_scraper.py`):
- Three large embedded JS snippets:
  - `_JS_EXTRACT_TWEETS` — pulls `article[data-testid="tweet"]`, detects retweets via `socialContext` banner, skips quote-tweet containers (`[data-testid="quoteTweet"]` / `div[role="link"][tabindex="0"]`), extracts id/author/full_name/text/timestamp/engagement counts.
  - `_JS_EXTRACT_COMMENTS` — extracts replies from a tweet's detail page, avoids text inside quote-tweet containers, distinguishes `reply` vs `quote_tweet` types.
- `scrape_twitter_query(query_url, hashtag, max_tweets, stop_date)` — paginated scroll through search results.
- `scrape_tweet_page(tweet_url, max_comments=500, skip_navigation=False)` — visits tweet detail page, returns `{deleted, text, comments}`.
- Resilience: `_pace()` enforces 5s between searches; `_recover_from_throttle()` waits with escalating cooldowns (60/120/300s).

**`UserProfileScraper`** (`src/scraper/user_scraper.py`):
- `scrape_profile(username, skip_navigation=False)` → `UserProfile | None`.
- Extracts username, full_name, bio, followers, following, location, website, verified, profile_image_url, banner_url, total_posts, account_created_at.
- Uses staleness check on previous UserName element to detect successful navigation.

## Bot Detection System (Suspicious Page)

The Suspicious page has two tabs: **Bot Detection** and **Coordinated Activity**.

### Signal Weights and Scoring

`SIGNAL_WEIGHTS` lives in `api/services/suspicious_signals.py` (imported into `api/main.py` as `_SIGNAL_WEIGHTS`). It defines 18 signals across four severity tiers:

| Weight | Signals (CRITICAL severity) |
|--------|---------------------------|
| 20 | `comment_campaigns` |

| Weight | Signals (HIGH severity) |
|--------|------------------------|
| 15 | `posting_bursts`, `new_account_high_activity`, `high_hate_aggression`, `engagement_anomaly`, `content_repetition`, `temporal_coordination`, `amplification_ring` |

| Weight | Signals (MEDIUM severity) |
|--------|--------------------------|
| 8 | `low_sentiment_variance`, `emotion_monotony`, `regular_posting_times`, `chameleon_users`, `hashtag_stuffing`, `url_spam_ratio` |

| Weight | Signals (LOW severity) |
|--------|----------------------|
| 4 | `suspicious_follower_ratio`, `high_edit_delete_rate`, `frequent_username_changes`, `suspicious_username_pattern` |

**Composite score** = `min(100, sum of triggered signal weights)` — see `bot_score_and_tier()`.

**Risk tiers**: critical >= 75, high >= 50, moderate >= 25, low < 25.

**Ablation**: `GET /api/suspicious?drop_signal=<name>` recomputes scores excluding a single signal — used for the Suspicious page's `AblationPanel` and the paper's robustness section.

### Signal Detection Notes

- **`new_account_high_activity`**: Uses `account_created_at` from profiles when available. When null, falls back to first-tweet date but excludes verified accounts and those with >10K followers. Activity threshold = `max(avg_tweets * 1.5, 10)`.
- **`high_edit_delete_rate`**: Excludes `truncation_artifact`, `url_artifact`, and `translation_artifact` categories from the count.
- **`comment_campaigns`** (signal #16): Detects users posting identical comments (≥50 chars) that appear from 2+ distinct accounts. Uses `JSON_TABLE` on `comments_json`, UNION across both tweet tables (with user-wins dedup), filters out `@grok` replies and `quote_tweet` types. Weight 20 (highest).
- **`temporal_coordination`** (signal #17): From pre-computed `coordination_groups` table. Detects users posting within 5-minute windows with ≥5 co-occurrences and ≥25% sync ratio. Threshold: `coordination_score >= 30`.
- **`amplification_ring`** (signal #18): From pre-computed `coordination_groups` table. Uses `network_edges` with `weight >= 3` to find mutual amplification clusters.
- **All signals**: No artificial `LIMIT` caps — all qualifying users are returned so composite scores reflect the full population.
- **Deduplication**: All signals use `union_tweets`/`_union_tweets` which deduplicate by tweet ID across both tables.
- **Chameleon criteria**: `tc >= 3 OR distinct_tags >= 2 OR pct >= 15` for domain qualification; user needs >= 3 domains.

### Coordinated Activity Tab (Campaigns)

The Coordinated Activity tab shows only **comment campaign detection** — temporal and amplification coordination remain as bot-detection signals only.

**Backend** (`GET /api/suspicious/campaigns`):
- Extracts comments from `comments_json` via `JSON_TABLE` across both tweet tables (UNION with dedup)
- Strips zero-width Unicode characters (U+200B, U+200C, U+200D, U+FEFF, U+00AD)
- Filters: `length >= 50`, excludes `@grok` replies, excludes `quote_tweet` type
- Groups by exact text match, requires `author_count >= 2`
- Sets `SESSION group_concat_max_len = 1000000` to prevent truncation
- Returns campaigns with member details, targeted posts, occurrence counts, time spans

**Frontend** (`CoordinatedActivityTab` in `suspicious/page.tsx`):
- Summary cards (campaigns, suspicious authors, duplicated comments, targeted posts)
- "Most Targeted Accounts" bar chart (clickable to filter)
- "Campaign Size Distribution" donut chart (clickable to filter)
- Filter bar: search member, target account dropdown, campaign size dropdown
- Expandable campaign cards showing: members with links to their specific tweet on X, duplicated text blockquote, verified interactions with timestamps and direct URLs, targeted posts, CSV export
- `CampaignMethodology` accordion at the bottom

## Feature Extraction (Dual EAV Tables)

`src/features/feature_extractor.py` writes per-user behavioral features to two tables in lockstep.

| Table | What's in it | Use for |
|-------|--------------|---------|
| `user_features_<suffix>` | Rates, ratios, averages, std, entropy, codes, **plus** mirrored counts/totals | Bot-detection signals, dashboard pivot, tree-based models |
| `user_features_raw_<suffix>` | Counts/totals/whole-account magnitudes only | K-Means / distance-based clustering |

**Split rule (`_is_raw_feature` in `src/features/feature_extractor.py:74`):**
A feature is "raw" iff:
1. It's in `_RAW_ONLY_FEATURES` (account_age_days, observation_days, followers_count, following_count, followers_change_total/_7d/_30d, total_profile_snapshots, contaminated_snapshots) — these go ONLY to the raw table, OR
2. Name starts with `total_`, OR
3. Name ends with `_count`.

`_RAW_ONLY_FEATURES` items go ONLY to the raw table; other counts/totals are mirrored into both tables.

**`_store_features_dual(rows)`**: single transaction per username writes to both tables. The raw table is stamped with `taxonomy_version` from `config.yaml`. The legacy single-table writer in `src/db/mysql_writer.py:upsert_features` is kept for backwards compatibility but new code MUST go through `_store_features_dual`.

## ML / Clustering Pipeline

Offline labeling pipeline (Jupyter notebook, separate from the dashboard). See [notebooks/README.md](notebooks/README.md) for setup.

### Promotion workflow

`scripts/promote_candidates.py` — promotes top-scoring hashtag-discovered candidates into `config.users`.

1. Reuses `api.routers.candidates._compute_candidates` for identical scoring.
2. Validates each username: regex (`^[A-Za-z0-9_]{1,15}$`) + dedup vs config + either an existing `user_profiles_<suffix>` row OR a `HEAD https://x.com/<u>` 200 response (rate-limited 1/sec; skip with `--skip-x-validation`).
3. With `--apply`: edits `config/config.yaml` via `ruamel.yaml` (preserves comments) and inserts a row in `promoted_candidates_<suffix>` with `status='pending'`.

The `promoted_candidates_<suffix>` ledger tracks each promoted user through three statuses, updated automatically by `FeatureExtractor._update_promotion_ledger` on every feature run:

* `pending`  — no tweets scraped yet
* `partial`  — at least one tweet scraped
* `complete` — `>=30` tweets and `>=5` profile snapshots

The notebook reads this column to color-code data completeness.

### Snapshot fallback

`scripts/snapshot_features.py` (and `.sh` wrapper) dumps the ML-relevant tables (`user_features_*`, `user_features_raw_*`, `user_profiles_*`, `user_labels_*`, `promoted_candidates_*`, `schema_versions_*`) into a single sqlite file under `data/snapshots/`. The notebook tries the `DATABASE_URL` SSH tunnel first and falls back to `data/snapshots/features_latest.sqlite`. The snapshot's `meta.exported_at` is printed by the notebook's load cell so stale data is visible.

### Notebook (`notebooks/candidate_clustering.ipynb`) — 12 cells

1. Reproducibility header (git SHA, taxonomy version, lib versions, `RANDOM_STATE = 42`).
2. Load features via tunnel-or-sqlite resolver.
3. Quality gate (`>= 30` tweets and `>= 3` snapshots).
4. Feature pruning (drop `>50%` missing, near-zero variance, `|r| > 0.9`, categorical-coded).
5. Three feature matrices: raw (log1p'd counts), rates, combined — each median-imputed and `StandardScaler`'d.
6. Exploratory K-Means (elbow + silhouette + bootstrap stability via mean ARI over 20 80%-resamples, warns if < 0.5).
7. Behavioral archetypes — five signatures (`bot_like`, `influencer`, `lurker`, `amplifier`, `chameleon`) defined **before** fitting; each centroid greedy-matched, unmatched centroids labeled `unknown`.
8. HDBSCAN cross-check on the same matrix; ARI vs k-means archetypes warns when below 0.2.
9. Raw-vs-rates-vs-combined comparison (silhouette, Davies-Bouldin, cross-rep ARI).
10. Save `joblib` artifact under `notebooks/models/kmeans_<taxonomy>_<date>.joblib` plus a JSON feature schema.
11. Write back archetype labels via `PUT /api/user-labels`, gated by `WRITE_BACK = False` default.
12. Dry-run preview of `scripts/promote_candidates.py` for the next promotion round.

### Reproducibility

- Notebook venv is **separate** from the scraper venv (`.venv-notebooks/`) so upgrades don't disrupt 24/7 scraping.
- `notebooks/requirements.txt` is fully pinned.
- Saved models include `run_meta` (git SHA, taxonomy version, sklearn version, run timestamp) so a future `joblib.load` can validate.
- All estimators use `random_state=42`.

### Common pitfalls (specific to this pipeline)

- **Don't write straight to `user_features` from new code** — go through `_store_features_dual` so the raw table stays in sync.
- **Don't use new feature names without thinking about the split** — names ending in `_count` or starting with `total_` go to both tables; ratios/averages/std go only to the rate table. Adding to `_RAW_ONLY_FEATURES` is appropriate for whole-account magnitudes (followers, age).
- **n / p ratio**: with ~100 users and ~50 features, pruning is what makes clustering legitimate. The notebook prints a warning when fewer than 10 features survive pruning.
- **Promotion before features exist**: notebook treats users with `status='pending'` as analysis-excluded; promoting + clustering on the same day will silently skip them.

## Change Detection System

### Single source of truth: `src/scraper/change_detection.py`

Both the scraper and the API import classifiers from this module:
- `_normalize_for_edit_check()` — strips URLs, zero-width chars, collapses whitespace.
- `_is_truncation_artifact(prev, curr)` — detects X's "Show more" truncation.
- `_is_translation_artifact(prev, curr)` / `_is_translation_artifact_api(...)` — detects auto-translate artifacts via script detection and word overlap.
- `_is_capture_artifact(...)` — broader capture-time false positives.
- `_classify_change_category(prev, curr)` — returns `url_artifact`, `translation_artifact`, or `genuine_edit`.

The scraper's `_build_change_row()` constructs records with all fields including `change_category`. Truncation and translation artifacts are silently swallowed (baseline updated, no record stored). Genuine edits are recorded in `post_changes_live`.

### API-side reclassification

`POST /api/changes/reclassify-categories` is a one-time migration to classify existing records using the consolidated classifiers.

### Frontend (`changes/page.tsx`)

- **Hide filters**: `hide_url_artifacts` and `hide_translations` checkboxes (both checked by default) — passed as API query params.
- **Content-only diff toggle**: strips URLs from both texts before diffing.
- **Word-level diff**: `WordDiff` component highlights additions/removals.

## Chameleon Detection System

**NLP** (`src/nlp/identity_classifier.py`):
- `_translate_to_english(text)` / `translate_bio(...)` — googletrans wrapper, only translates if `_NON_LATIN_RE` matches (Hebrew + Arabic ranges).
- `ROLE_KEYWORDS` — 9+ categories: politician, doctor_medical, journalist_media, business_finance, tech_engineer, fitness_sports, legal, ..., student.
- `classify_role(bio)` → `(category, confidence)`.
- `compute_similarity(bio_a, bio_b)` — sentence-transformers `all-MiniLM-L6-v2`, lazy-loaded; cosine similarity in [0, 1].
- `analyze_transition(old_bio, new_bio)` — produces roles, similarity, distance, change flags, `is_significant` (>0.5), `is_dramatic` (>0.7).
- `compute_chameleon_score(...)` — composite 0–100: bio_distance up to 40 (>0.5) or 20 (>0.3); role +25; name +15; image +10; location/website/banner +5 each.
- `severity_tier(score)` — `critical` (≥75), `high` (≥50), medium, low.

**Backend** (`POST /api/chameleons/compute`): processes profile snapshot pairs, runs NLP, stores events in `chameleon_events_live`.

**Frontend** (`/chameleons`): summary stats, event list, histogram, timeline, leaderboard, stability metrics, bio diffs.

## Network Graph System

**Backend** (`api/routers/network.py`, mounted at `/api/network`):
- `POST /compute` — Builds three edge types via `_add(src, tgt, etype, tweet_id)`:
  - `mention` — extracted from tweet text via regex `@(\w{1,15})`.
  - `reply` — from `is_reply`/`in_reply_to` columns AND from `comments_json` authors.
  - `retweet` — from `is_retweet`/`retweeted_by` columns.
  - Uses `seen_ids` set to dedup the hashtag-table leg against user-table tweets. Truncates `network_edges_<suffix>`, batch-inserts (size 500), keeps up to 5 sample tweet IDs per edge.
- `GET /graph` — Filters by `edge_type`, `min_weight`, `limit` (≤2000). Returns nodes (with `tweet_count`, `degree`, `is_monitored`, `profile_image_url`, `followers`) + edges.
- `GET /stats` — Total nodes/edges, type counts, top 15 mentioned/mentioners/strongest edges, last_computed_at.
- `GET /user/{username}` — Ego network: all edges where user is source or target, plus top 20 connections.

**Frontend** (`/network`): Force-directed graph using `react-force-graph-2d`, with filters, stats, and per-user ego view.

## Frontend Conventions (dashboard/)

### Next.js App Router

All pages are in `dashboard/app/*/page.tsx`. Most use `"use client"` (client-side rendering with API calls). Each page directory may also contain `loading.tsx` and `error.tsx`.

### Sidebar Navigation

The sidebar (`components/sidebar.tsx`) lists the primary pages: Dashboard, Tweets, Profiles, User Lookup, Changes, Analytics, Suspicious, Chameleons, Network, Quality, Architecture, Logs, Settings. The Footer has theme toggles, an Adminer link, and DB credentials. A `landing/` page is also present.

### Dashboard Pages

| Path | Purpose |
|------|---------|
| `page.tsx` | Home — health, DB stats, scraper controls, live cycle overlay |
| `tweets/page.tsx` | Feed tab + Threads & Replies tab |
| `profiles/page.tsx` | Profile snapshot browser |
| `user/page.tsx` | User Lookup hub (search, top users, recent) |
| `user/[username]/page.tsx` | Per-user dossier (bot signals, sentiment, engagement, heatmap) |
| `changes/page.tsx` | Edit/deletion detection with artifact-hide filters |
| `analytics/page.tsx` | Analytics multi-tab (Overview, Sentiment, Comments, Methodology) |
| `analytics/comments/` | Comment analytics drill-down |
| `analytics/deep-dive/` | Deep-dive analytics views |
| `analytics/sentiment/` | Sentiment analytics page |
| `analytics/profile-history/page.tsx` | Per-user follower/following timeseries |
| `analytics/features/page.tsx` | Bot-detection feature pivot |
| `analytics/_components/` | Internal analytics sub-components |
| `suspicious/page.tsx` | Bot Detection + Coordinated Activity tabs |
| `chameleons/page.tsx` | Chameleon identity-change tracking |
| `network/page.tsx` | Force-directed interaction graph |
| `architecture/page.tsx` | System architecture diagram (React Flow) |
| `quality/page.tsx` | Data-quality dashboard |
| `landing/page.tsx` | Landing/marketing page |
| `settings/page.tsx` | Config editor, labels, DB tools, scraper controls |
| `logs/page.tsx` | Scraper log viewer |

### Dashboard Components (`dashboard/components/`)

| Component | Purpose |
|-----------|---------|
| `ablation-panel.tsx` | UI for `drop_signal` ablation on Suspicious page |
| `adaptive-state-panel.tsx` | Visualizes adaptive scheduler demotion state |
| `bio-diff.tsx` | Bio text diff for chameleon events |
| `breadcrumb.tsx` | Breadcrumb navigation |
| `card.tsx` | Bordered panel with accent variants |
| `command-palette.tsx` | Cmd-K command palette |
| `copy-button.tsx` | Clipboard copy button |
| `demo-tour.tsx` | Guided walkthrough |
| `export-button.tsx` | CSV/JSON export dropdown |
| `filter-chips.tsx` | Active filter pills with remove/clear |
| `health-banner.tsx` | API/DB health status banner |
| `heatmap-grid.tsx` | Day×hour heatmap grid |
| `iaa-widget.tsx` | Inter-annotator agreement widget |
| `kpi.tsx` | KPI stat card |
| `layout-shell.tsx` | App shell wrapper |
| `live-cycle-overlay.tsx` | Live scraper cycle progress overlay |
| `methodology-panel.tsx` | Collapsible methodology sections |
| `pagination.tsx` | Page controls |
| `query-provider.tsx` | TanStack Query provider |
| `scraper-metrics-card.tsx` | Per-cycle scraper metrics card |
| `searchable-select.tsx` | Dropdown with search |
| `sent-bar.tsx` | Sentiment score bar |
| `sidebar.tsx` | Navigation links + theme toggle |
| `skeleton.tsx`, `skeletons.tsx` | Loading placeholders |
| `sort-header.tsx` | Sortable table column header |
| `status-badge.tsx` | Change verification/link status |
| `storyline-chapters.tsx` | Storyline-style narrative chapters |
| `suspicious-ticker.tsx` | Live ticker of suspicious activity |
| `theme-provider.tsx` | next-themes wrapper |
| `time-ago.tsx` | Relative timestamp formatter |
| `time-range-picker.tsx` | Date range presets + custom |
| `user-label-badge.tsx` | Per-user research label display/edit |
| `user-story-card.tsx` | User narrative card |
| `ui/` | `chart-theme.ts`, `empty-state.tsx`, `index.ts`, `section-header.tsx`, `stat-card.tsx` |

### API client

All API calls go through `dashboard/lib/api.ts`. The `api` object exports typed functions. Query parameters use the `QueryParams` type (`Record<string, string | number | undefined | boolean>`) and are serialized via the `qs()` helper.

When adding a new API call, add it to the `api` object in `api.ts` with proper TypeScript types.

### State management

TanStack Query is wired up via `query-provider.tsx` for server-state caching. Pages still use local `useState` + `useCallback` + `useEffect` for filter-driven reloads. User labels are shared via React context (`UserLabelsProvider`).

### Styling

- **Tailwind CSS 4** with dark theme (`bg-zinc-900`, `bg-zinc-950`).
- **Do NOT use dynamic Tailwind classes** like `bg-${color}-500` — Tailwind PurgeCSS can't detect them. Use explicit full class names.
- Icons from `lucide-react`.
- Charts from `recharts` (v3).
- Architecture diagram uses React Flow.

### Filter components

- `ActiveFilters` interface in `dashboard/components/filter-chips.tsx` defines all filter keys.
- Filter chips display active filters with remove buttons.
- When adding a new filter: update `ActiveFilters` interface, add to `labels` map, add UI control, pass to API params, add to `useCallback` dependency array.

### React keys

When rendering lists from data that may come from queries combining both tweet tables, items can be duplicated. Always deduplicate and use composite keys (e.g., `${group}-${id}-${idx}`).

## Sentiment Analysis

Primary track uses `pysentimiento` (English sentiment/emotion/hate) with a `googletrans` fallback that translates non-Latin scripts (Hebrew, Arabic) to English before scoring. Translated text is preserved in `tweet_sentiment_live.translated_text` and the original language in `source_lang`. Tweets where translation fails are labeled as `skipped` with `model_used: "non_english"`; skipped rows are excluded from sentiment metrics via `skip_clause = " AND s.label != 'skipped'"`.

Implementation (`src/nlp/sentiment.py`):
- Three pysentimiento English analyzers loaded at init: `sentiment` (POS/NEG/NEU), `emotion` (joy/sadness/anger/surprise/disgust/fear/others), `hate_speech` (hateful/targeted/aggressive).
- `_detect_script(text)` returns `'hebrew'`, `'latin'`, or `'other'` via Unicode regex (`[\u0590-\u05FF]` for Hebrew, `[A-Za-z]` for Latin).
- `_clean_tweet` strips URLs, @mentions, excess whitespace before scoring.
- `analyze_batch(texts, batch_size=500)` collects all non-Latin texts in a chunk first, translates them as a group (with 0.1s sleep between calls), then analyzes everything. `compound = pos − neg`. `is_hateful = 1 if hateful > 0.5`.

The sentiment table also stores emotion scores (`joy`, `sadness`, `anger`, `surprise`, `disgust`, `fear`), `dominant_emotion`, and hate/aggression scores (`hateful`, `aggressive`, `targeted`, `is_hateful`).

**Comment sentiment** is stored separately in `comment_sentiment_live` with the same schema. Computed via `POST /api/sentiment/compute-comments`.

**Paper agreement track.** A secondary, native-multilingual model (`cardiffnlp/twitter-xlm-roberta-base-sentiment`) — implemented in `src/nlp/sentiment_xlmr.py` — is run offline on a stratified sample via `scripts/rescore_sentiment.py` and stored in `tweet_sentiment_alt_live`. `paper/notebooks/sentiment_agreement.py` joins the two tables to produce the paper's Table 4. See `paper/methodology/multilingual-sentiment.md` for scope and caveats. Full AlephBERT/CAMeLBERT coverage remains future work.

## Common Pitfalls

1. **Two tweet tables**: Almost every query needs to handle both `tweets_users_posts` and `tweets_hashtags_posts` with different filter syntax. Missing one table or using the wrong filter syntax is the most common bug. Always use `union_tweets`/`union_tweets_user`/`union_tweets_cte` from `api/helpers/sql.py`.

2. **BigInt IDs**: Always convert tweet IDs to strings before sending to the frontend. Use `_safe_value()` from `api/db.py`.

3. **UNION ALL double-counting**: Never use plain `UNION ALL` for cross-table queries. Use the user-wins helpers in `api/helpers/sql.py`. Do NOT mix `MIN(_source)` and `MAX(_source)` patterns — all consolidated helpers use user-wins.

4. **Tailwind dynamic classes**: Never construct class names dynamically. Use explicit names or conditional expressions with full class strings.

5. **React key uniqueness**: Tweets can appear in both tables. Always deduplicate or use composite keys.

6. **Hebrew/Arabic content**: pysentimiento is English-only, so non-Latin scripts are translated via `googletrans` first. Translation failures mark the tweet as `skipped`. The `_detect_script()` function must run before scoring. For the paper, agreement is measured against native XLM-R (`tweet_sentiment_alt_live`).

7. **CORS**: The API allows origins listed in the `CORS_ORIGINS` env var (defaults include `localhost:3000` and `127.0.0.1:3000`). If running on a different port or via ngrok, update `CORS_ORIGINS`.

8. **Filter parity**: When adding a new metric to analytics, it MUST respect all 7 filters (date_from, date_to, username, hashtag, domain, taxonomy_level, source) to match the rest of the dashboard.

9. **Change detection artifacts**: URL artifacts and translation artifacts are false positives. The scraper silently swallows them; the API hides them by default via `hide_url_artifacts`/`hide_translations`. New change queries should respect `change_category`. Use the consolidated classifiers in `src/scraper/change_detection.py` — do NOT reintroduce duplicates in `api/main.py`.

10. **Bot detection signal caps**: Signals must NOT have `LIMIT` clauses — return all qualifying users so composite scores are accurate across the full population.

11. **Campaign quote-tweet filtering**: Campaign queries must exclude `quote_tweet` type comments via `COALESCE(jt.comment_type, 'reply') != 'quote_tweet'`. Legacy data may have `type: null` which defaults to "reply" — if verified as quote tweets on X, fix manually in `comments_json`.

12. **GROUP_CONCAT truncation**: Campaign queries that use `GROUP_CONCAT` must first set `SESSION group_concat_max_len = 1000000` to avoid silent truncation of author/post-id lists.

13. **Routers vs main.py**: Network, candidates, quality, jobs, metrics, and health endpoints are in `api/routers/`, NOT in `api/main.py`. They are mounted via `app.include_router()`.

14. **Helpers / signals modules**: `SIGNAL_WEIGHTS` is in `api/services/suspicious_signals.py`; SQL union helpers are in `api/helpers/sql.py`; filter helpers are in `api/helpers/filters.py`; engine + `_safe_value` are in `api/db.py`. Don't duplicate these in `api/main.py`.

15. **Dual feature tables**: Always go through `_store_features_dual` in `src/features/feature_extractor.py`. Writing directly to `user_features` will desync the raw table and break the clustering notebook.

## Running the Project

```bash
./setup.sh              # One-time: venv, deps, MySQL, Adminer
./start_chrome.sh       # Start Chrome with remote debugging on :9222
# Log into X in Chrome
./start_dashboard.sh    # Start API (:8000) + dashboard (:3000)
```

On the VM after pulling changes: `git pull && ./start_dashboard.sh`

To start the scraper: `./run_monitor.sh` or use the dashboard UI (Home → Start Scraper). On the production VM the scraper also runs as `scraper.service` (systemd).

## Testing

```bash
source .venv/bin/activate
pytest
```

Pytest is configured in `pyproject.toml` to run both test trees together:
- `tests/` — scraper-side: `test_change_classification.py`, `test_change_detection.py`, `test_core.py`, `test_scrape_outcomes.py`.
- `api/tests/` — API-side: `test_endpoints.py`, `test_health.py`, `test_deps.py`, `test_sql_helpers.py`, `test_sql_injection.py`, `test_union_helpers.py`, `test_suspicious_signals.py`, `test_suspicious_ablation.py`.

`testpaths = ["tests", "api/tests"]`, `python_files = ["test_*.py"]`, `--import-mode=importlib` so both `conftest.py` files coexist. Ruff (target py310, line-length 120, selects E/F/W/I/B/UP) and mypy are also configured. Pre-commit hooks live in `.pre-commit-config.yaml`; CI is wired via `.github/`.

## Environment

- Development: macOS (local)
- Production: Linux VM (Proxmox), 4 CPUs, 64GB RAM, 150GB disk
- MySQL: Docker container (port 3306) + Adminer (port 8080)
- Python: 3.10+ with venvs at `.venv/` (scraper/API) and `.venv-notebooks/` (notebooks, isolated for reproducibility)
- Node: 18+ (dashboard)
- Current DB size: ~69 MB for ~57K tweets (~12 MB per 10K tweets)

## Project Poster & SVG Diagrams (`assets/svg/`)

Hand-built vector assets for the academic poster (SCE Tech Fest). These are presentation
artifacts, **not** part of the runtime system — no code imports them. They live entirely under
`assets/svg/`.

| File | What it is |
|------|-----------|
| `poster-sce.svg` | **Primary, current poster.** Landscape (viewBox `0 0 960 540`) built on the SCE Computer Sciences template. The template header (logos, "Computer Sciences" band) is a base64-embedded PNG (`poster-template-bg.png`) drawn as the background `<image>`; the screen-number label is covered by a gray patch and replaced with Students/Advisor text. Everything below the teal line (~y=112) is hand-authored SVG: Introduction, a wordless **Live Dashboard** mock panel (replaced the old "5 Research Domains" wheel), Methods (Live Pipeline + Technology Stack), Activity Heatmap, Contributions + Scraper cycle, and Results (composite-score table, Risk Tiers, Coordinated Activity bot-ring/organic graphs). |
| `X-Monitoring-Poster-Final.pdf` | The delivered PDF, exported from `poster-sce.svg`. The canonical output filename. |
| `poster-sce.pdf` / `poster-sce.png` | Same content, PDF/PNG exports kept in sync with the SVG. |
| `poster-a0.svg` / `.pdf` | Earlier A0 **portrait** variant (viewBox `0 0 840 1188`) in a lecturer's template style. Superseded by `poster-sce.svg`; kept for reference. |
| `poster.svg` / `.png` | The first standalone portrait poster (pre-template). Historical. |
| `poster-template-bg.png` | High-res raster of the SCE template, embedded as base64 into `poster-sce.svg`. |
| `01..06-*.svg` | Six standalone diagrams (system architecture, tech stack, research domains, bot-detection signals, scraper cycle, coordination network). Source components; condensed versions are inlined into the posters. |

### Conventions when editing the poster

- **Header is fixed/baked-in.** The SCE template title band above the teal line is part of the
  embedded background PNG — text there (e.g. "Methods:", "Introduction:", quadrant labels) cannot be
  moved. Only overlay/cover it. Sub-headers and body content are the editable SVG layers.
- **Special characters must use XML numeric entities** (e.g. `&#183;` for `·`, `&#8250;` for `›`,
  `&#931;` for `Σ`, `&#8805;` for `≥`, `&#8212;` for `—`, Hebrew as `&#1497;…`). Raw glyphs break the
  `xml.dom.minidom` validation step and some renderers.
- **Validate then render before exporting:** `python3 -c "import xml.dom.minidom; xml.dom.minidom.parse('assets/svg/poster-sce.svg')"`, preview in Chrome, then export.
- **Export to PDF** with cairosvg (installed in `.venv`), forcing the template page size:
  ```bash
  python3 -c "import cairosvg; cairosvg.svg2pdf(url='assets/svg/poster-sce.svg', write_to='assets/svg/X-Monitoring-Poster-Final.pdf', parent_width=959.76, parent_height=540, scale=959.76/720)"
  ```
  Keep `X-Monitoring-Poster-Final.pdf` and `poster-sce.pdf` in sync. Result page size ≈ 959.5 × 539.9 pt.
- **Scratch renders** (crops, screenshots, intermediate PNGs) go in `tmp/` and are **not** committed.
