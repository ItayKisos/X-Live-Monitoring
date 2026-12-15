# Paper reproducibility packet

Everything a reviewer needs to rerun the analyses behind the paper, without
having to read the whole codebase.

## Layout

```
paper/
  README.md                     ← you are here
  methodology/
    signal-weights.md           ← rationale for each of the 18 bot signals + weights
    taxonomy-versioning.md      ← how hashtag taxonomy changes are tracked
    labeling-protocol.md        ← ground-truth labels + inter-annotator agreement
    multilingual-sentiment.md   ← plan + status of mBERT / XLM-R integration
  schema/                       ← frozen DDL snapshot at the paper's cutoff date
  fixtures/                     ← redacted SQL dumps reviewers can load
  notebooks/                    ← scripts that recompute paper tables/figures
```

## How to reproduce

1. `docker compose up -d mysql` — starts the DB container.
2. `mysql -u xuser -p x_scraper_live < paper/fixtures/redacted_sample.sql`
   (fixture is generated; see `fixtures/README.md`).
3. `pip install -r requirements.txt` — pinned for reproducibility.
4. `python -m uvicorn api.main:app --host 0.0.0.0 --port 8000` — starts the API.
5. Run any `paper/notebooks/*.py` script to regenerate the corresponding table
   or figure. Scripts write outputs to `paper/outputs/`.

## Versioning

Every paper run is tagged with:

- `taxonomy_version` — string column on `scraper_features_live.taxonomy_version`
  (see `methodology/taxonomy-versioning.md`).
- `signal_weights_version` — hash of the `_SIGNAL_WEIGHTS` dict in
  `api/main.py`; logged in each row of `suspicious_snapshots_live`.
- `git_sha` — the commit used to generate the row.

If you change any of the above between runs, split results by version in your
analysis — do **not** pool them.
