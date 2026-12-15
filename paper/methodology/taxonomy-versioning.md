# Hashtag taxonomy versioning

## The problem

The hashtag taxonomy lives in `config/config.yaml` under `hashtag_domains`.
Any change (adding `#newcampaign`, splitting a category, renaming a bucket)
silently alters retrospective aggregates: an old tweet that matched nothing
yesterday now matches `protest/v2`. Without versioning, we can't reliably
say "this chart covers taxonomy v1.0" in the paper.

## The scheme

Every feature row and sentiment row is tagged with `taxonomy_version`, a
string of the form `vMAJOR.MINOR` (e.g. `v1.0`, `v1.1`, `v2.0`).

- **MAJOR** bumps: incompatible change — categories renamed or removed,
  hashtags re-bucketed. Re-run from scratch; do not mix majors.
- **MINOR** bumps: additive — new hashtag added to an existing category.
  Analyses that only care about the aggregate "category total" can pool
  across minors, but the paper's per-hashtag breakdowns must split by minor.

## Where it lives

1. `config/config.yaml` declares the current version:

   ```yaml
   taxonomy_version: "v1.2"
   hashtag_domains:
     protest:
       - ...
   ```

2. The scraper reads it via `ScraperConfig.taxonomy_version` and writes
   it into:
   - `scraper_features_live.taxonomy_version`
   - `tweet_sentiment_live.taxonomy_version` (for runs where sentiment
     depends on the tag set)
   - `suspicious_snapshots_live.taxonomy_version`

3. The API exposes `GET /api/taxonomy/history` which lists every
   `(taxonomy_version, first_seen_at, last_seen_at, row_count)` tuple —
   reviewers see the full version timeline without reading git log.

## Upgrade procedure

When you edit `config.yaml`:

1. Bump `taxonomy_version` at the top of the file.
2. Add a line to `paper/methodology/taxonomy-changelog.md` stating:
   - The version
   - What changed and why
   - Whether existing rows need rebucketing
3. Commit `config.yaml` and the changelog together.
4. Run `python scripts/retag_features.py --version v1.3` if you want old
   rows rebucketed (major bumps only — otherwise pool across versions).

## In the paper

- Mention the taxonomy version used for every figure in its caption.
- The reproducibility packet (`paper/fixtures/`) captures the exact version
  used for the published numbers.
- If multiple versions are pooled, report the split in a supplementary table.
