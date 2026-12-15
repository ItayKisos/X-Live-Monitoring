# Notebooks / recompute scripts

One script per paper figure or table. Each script:

1. Reads from the DB (or `paper/fixtures/redacted_sample.sql` if the real
   tables are absent).
2. Writes output to `paper/outputs/<fig_or_table>.{png,csv,json}`.
3. Prints the git SHA + `taxonomy_version` at the top so the provenance is
   always on the figure.

## Planned scripts

| Script                     | Paper artefact                             | Status |
| -------------------------- | ------------------------------------------ | ------ |
| `plot_signal_distribution.py` | Fig 2 — per-signal trigger frequency       | TODO   |
| `plot_risk_tiers.py`          | Fig 3 — risk tier distribution by user label | TODO   |
| `compute_iaa.py`              | Table 1 — inter-annotator agreement         | TODO   |
| `ablation_signals.py`         | Table 3 — Kendall τ under per-signal ablation | TODO   |
| `sentiment_agreement.py`      | Table 4 — VADER vs XLM-R vs AlephBERT agreement | TODO   |

Add new scripts as the paper grows; keep each one self-contained enough
that reviewers can run a single script and get a single artefact.
