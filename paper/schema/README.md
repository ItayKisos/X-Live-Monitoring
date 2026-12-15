# Schema snapshots

Frozen DDL + migration history at paper cutoff dates. Each subdirectory is
named `YYYY-MM-DD/` and contains:

```
YYYY-MM-DD/
  schema.sql                 — `mysqldump --no-data` of the current DB
  applied_migrations.txt     — rows from `schema_versions_<suffix>` at cutoff
  config_snapshot.yaml       — copy of config/config.yaml at cutoff
  git_sha.txt                — one-line commit SHA used for the dump
```

## Generate

```bash
# Cuts at today's UTC date.
scripts/snapshot_schema.sh

# Or a specific date (used for the output folder name only).
scripts/snapshot_schema.sh 2026-04-22
```

Or via the Makefile:

```bash
make -C paper schema-snapshot
```

The script reads `config/config.yaml` to derive the DB URL and table
suffix; you can override with `DATABASE_URL=...` or `TABLE_SUFFIX=...`.

If `mysqldump` isn't on `$PATH`, the script falls back to a
`SHOW CREATE TABLE` loop via SQLAlchemy — slower but functional.

## Why this exists

- The paper claims to use a specific schema; without a snapshot, reviewers
  can't tell whether the code they're running today matches the numbers
  we reported.
- The versioned migration runner in [`api/migrations/`](../../api/migrations/)
  gives us the forward path; the snapshot pins "this was the shape on the
  day we froze the numbers".
- `config_snapshot.yaml` captures the active `taxonomy_version`, so joining
  the snapshot with the data fixture gives a fully self-describing
  reproducibility packet.

## What's committed

The generated `YYYY-MM-DD/` folder is safe to commit — DDL is not PII.
Keep the folder per cutoff date so we always have a verifiable lineage.
