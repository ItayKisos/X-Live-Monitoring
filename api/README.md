# API layout

The single-file `api/main.py` is being split up incrementally. Today:

```
api/
  main.py              # the remaining endpoints + app factory
  db.py                # shared engine, reflection, safe_value, check_sql_param
  deps.py              # FastAPI dependencies: auth (X-API-Key), rate_limit()
  helpers/             # pure filter / pagination helpers
  services/
    jobs.py            # background-job state machine (jobs_<suffix> table)
  routers/
    health.py          # GET /api/health (extracted)
    jobs.py            # GET /api/jobs, /api/jobs/{id} (extracted)
    network.py         # /api/network/* (extracted)
  migrations/
    __init__.py        # tiny forward-only runner (Alembic replacement)
    001_performance_indexes.py
  tests/               # pytest tests for the API
```

New routers should:

1. Live under `api/routers/`.
2. Keep business logic out — push it to `api/services/`.
3. Use `from api.db import get_engine, get_suffix, safe_value, check_sql_param`.
4. When they kick off long work, call `api.services.jobs.create_job()`
   and use FastAPI `BackgroundTasks`. Never run minute-long work inline.

## Config / env

| Variable         | Purpose                                          | Default                                   |
| ---------------- | ------------------------------------------------ | ----------------------------------------- |
| `DATABASE_URL`   | Override MySQL DSN                               | `mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live` |
| `CORS_ORIGINS`   | Comma-separated CORS allow-list                  | `http://localhost:3000,http://127.0.0.1:3000` |
| `X_API_KEY`      | When set, all routes require `X-API-Key` header  | empty (disabled)                          |
| `X_ENV`          | `dev` → uvicorn --reload, `prod` → 2 workers     | `dev`                                     |

## Migrations

Forward-only. Create `api/migrations/NNN_name.py` with:

```python
def upgrade(conn, suffix: str) -> None:
    conn.execute(text(f"ALTER TABLE `users_{suffix}` ADD COLUMN ..."))
```

They run on the first `reflect_tables()` call after startup and are tracked
in `schema_versions_<suffix>`.
