# Notebooks

Jupyter notebooks for the candidate-labeling clustering pipeline. See the
plan at `.cursor/plans/candidate-labeling-clustering_*.plan.md` for the
full design.

## What's here

- `candidate_clustering.ipynb` — main pipeline: pulls features, prunes,
  fits K-Means + HDBSCAN, validates against predefined behavioral
  archetypes, writes archetype labels back to `user_labels_live`. Saves
  the trained model under `notebooks/models/` for reproducibility.
- `requirements.txt` — pinned dependencies. **Use a separate venv** from
  the scraper venv so notebook upgrades don't disrupt 24/7 scraping.
- `models/` (gitignored) — saved `joblib` artifacts named
  `kmeans_<taxonomy_version>_<YYYY-MM-DD>.joblib`.

## Setup

```bash
cd /path/to/X-Final-Project-live-monitoring
python3 -m venv .venv-notebooks
source .venv-notebooks/bin/activate
pip install --only-binary=:all: -r notebooks/requirements.txt

# Register the kernel so JupyterLab picks it up automatically:
python3 -m ipykernel install --user \
    --name x-monitoring-notebooks \
    --display-name "X-Monitoring (notebooks)"
```

The notebook's `kernelspec` is pinned to `x-monitoring-notebooks`, so
opening `candidate_clustering.ipynb` will auto-select the correct
kernel.

### A note on Python 3.14 + HDBSCAN

`hdbscan` does not yet ship a wheel for Python 3.14 (as of 2026-05). On
3.14 it is commented out in `requirements.txt` and the notebook's
HDBSCAN cross-check cell soft-fails with a printed message. K-Means +
behavioral-archetype labeling (the primary pipeline) is unaffected.

To enable HDBSCAN, use Python 3.11 or 3.12:

```bash
brew install python@3.12
/opt/homebrew/opt/python@3.12/bin/python3.12 -m venv .venv-notebooks
# then uncomment hdbscan in notebooks/requirements.txt and reinstall.
```

## Launching the notebook

```bash
source .venv-notebooks/bin/activate
jupyter lab notebooks/candidate_clustering.ipynb
```

## Connecting to the database

The notebook reads `DATABASE_URL` from the environment and falls back to
a local SQLite snapshot if the DB is unreachable.

### Option A — SSH tunnel to the Linux scraper (live data)

Open a tunnel in a separate terminal:

```bash
ssh -N -L 3306:localhost:3306 <user>@<linux-host>
```

Then in the notebook venv:

```bash
export DATABASE_URL='mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live'
jupyter lab notebooks/candidate_clustering.ipynb
```

### Option B — Local SQLite snapshot (offline / no tunnel)

On the Linux host, run the snapshot script periodically:

```bash
scripts/snapshot_features.sh                 # writes data/snapshots/features_latest.sqlite
```

From your Mac, pull it over:

```bash
rsync -avz <linux-host>:/path/to/repo/data/snapshots/features_latest.sqlite \
           data/snapshots/features_latest.sqlite
```

Then run the notebook **without** `DATABASE_URL` set — it will
auto-detect and use the snapshot. The notebook header prints the
snapshot's `exported_at` timestamp so you can spot stale data.

## Reproducibility

Every run stamps:

- Git SHA (`git rev-parse HEAD`)
- `taxonomy_version` from `config/config.yaml`
- Run timestamp (UTC)
- Library versions

Saved models (`joblib.dump(...)`) include the feature schema in
`models/feature_schema_<taxonomy_version>.json` so a future load can
verify the same features are present.

## Running the promotion script from the notebook

The notebook's last cell shells out to `scripts/promote_candidates.py
--top-n 50 --dry-run` and shows the proposed config diff inline. To
apply, run the script directly from the project root:

```bash
python3 scripts/promote_candidates.py --top-n 50 --apply
git diff config/config.yaml
git commit -am 'promote candidates' && git push
```

The Linux scraper picks up new users on its next pull.
