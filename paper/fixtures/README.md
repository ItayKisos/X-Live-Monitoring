# Fixtures

Redacted SQL snapshots used to (a) reproduce paper figures and (b) seed the
integration test suite.

## How to generate

```bash
# Pick a durable, non-committed salt so repeated runs produce stable hashes.
export PAPER_FIXTURE_SALT=$(python -c 'import secrets; print(secrets.token_hex(16))')

python scripts/make_paper_fixture.py \
    --users 10 \
    --since 2025-01-01 \
    --until 2025-01-14
```

Or via the Makefile:

```bash
make -C paper fixture
```

The script:

1. Pulls a stratified sample: N users per labeled class (`bot`, `suspect`,
   `cyborg`, `influencer`, `news`, `normal`, `unknown`), plus the top active
   unlabeled users so small DBs still yield data.
2. Hashes every handle using `sha256(handle + PAPER_FIXTURE_SALT)[:12]`,
   prefixed with `u_` (e.g. `u_3f9a2c1d8b4e`). The salt is stamped into
   `manifest.json` (gitignored) so co-authors can verify hashes privately.
3. Strips PII: bio truncated to 240 chars, `profile_image_url` /
   `profile_banner_url` / `website` wiped, `comments_json` payload dropped.
4. Emits renamed tables (`tweets_users_posts_fixture`, etc.) so reviewers
   can load the fixture side-by-side with their own `_live` tables
   without collision.

## Output layout

```
paper/fixtures/YYYY-MM-DD/
  fixture.sql.gz     — gzipped DDL + INSERT statements
  manifest.json      — row counts, git SHA, taxonomy_version, salt (local)
  .gitignore         — keeps fixture.sql.gz + manifest.json out of git
```

## How to load

```bash
gunzip -c paper/fixtures/YYYY-MM-DD/fixture.sql.gz | \
    mysql -u xuser -p x_scraper_live
```

The fixture creates its own tables (`tweets_users_posts_fixture`, etc.) so
it won't collide with `_live` data. Point `config.yaml`'s `db.table_suffix`
at `fixture` to let the API read from it, or rename tables if you want a
dedicated reviewer DB.

## What's committed vs what isn't

- **Not committed**: the generated `fixture.sql.gz` and `manifest.json`
  (they carry the salt and full redacted rows). The per-run `.gitignore`
  inside each YYYY-MM-DD folder enforces this.
- **Committed**: this README plus the generator script itself.

Reviewers who want our exact numbers should request the gzipped fixture
out-of-band; our paper cites the git SHA in `manifest.json` so they can
compare hashes.
