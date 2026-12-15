"""Figure 3 — risk-tier distribution per label class.

Joins every monitored user's bot-score risk tier (``critical``, ``high``,
``moderate``, ``low``) with their consensus label in
``user_labels_<suffix>``. Produces a stacked bar chart showing how the
risk-tier mix differs per label — the visual justification for why
``bot``/``suspect`` labels concentrate in the upper tiers.

Outputs
-------
* ``paper/outputs/fig3_risk_tiers.png``
* ``paper/outputs/fig3_risk_tiers.pdf``
* ``paper/outputs/fig3_risk_tiers.provenance.json``

Users with no label are bucketed as ``(unlabeled)``. Tiers come from the
same ``_bot_score_and_tier`` helper used by the live API, so figure and
API stay in lock-step.

Usage
-----
    python paper/notebooks/plot_risk_tiers.py [--fixture]
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import defaultdict
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _provenance import Provenance, resolve_outputs_dir  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("fig3")

_TIER_ORDER = ["low", "moderate", "high", "critical"]
_TIER_COLORS = {
    "low": "#2ca02c",
    "moderate": "#ffbb33",
    "high": "#ff7f0e",
    "critical": "#d62728",
}


def _load() -> dict[str, dict[str, int]]:
    """Return ``{label: {tier: count}}`` across all labeled users."""
    from sqlalchemy import text
    from api.db import get_engine, get_suffix
    from api.main import _bot_score_and_tier

    suffix = get_suffix()
    feat_tbl = f"user_features_{suffix}"
    label_tbl = f"user_labels_{suffix}"

    eng = get_engine()
    triggers_per_user: dict[str, list[str]] = defaultdict(list)
    labels: dict[str, str] = {}

    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT username, feature_name FROM `{feat_tbl}` "
            f"WHERE feature_name LIKE 'signal_%%'"
        )).fetchall()
        for uname, feat in rows:
            if uname and feat:
                triggers_per_user[uname].append(str(feat).replace("signal_", ""))

        label_rows = conn.execute(text(
            f"SELECT username, label FROM `{label_tbl}`"
        )).fetchall()
        for uname, lbl in label_rows:
            if uname:
                labels[uname] = str(lbl) if lbl else "(unlabeled)"

    all_users = set(triggers_per_user) | set(labels)
    per_label: dict[str, dict[str, int]] = defaultdict(lambda: {t: 0 for t in _TIER_ORDER})
    for uname in all_users:
        triggered = triggers_per_user.get(uname, [])
        _score, tier = _bot_score_and_tier(triggered)
        lbl = labels.get(uname, "(unlabeled)")
        per_label[lbl][tier] += 1
    return per_label


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--fixture", action="store_true",
                    help="No-op today — script always reads from DB. Flag kept for Makefile symmetry.")
    ap.add_argument("--min-users", type=int, default=3,
                    help="Drop label classes with fewer than N users (noise floor).")
    args = ap.parse_args()

    per_label = _load()
    # Keep stable ordering: unlabeled last, otherwise by descending total.
    def _sort_key(kv):
        label, tiers = kv
        total = sum(tiers.values())
        return (label == "(unlabeled)", -total, label)
    items = [(k, v) for k, v in sorted(per_label.items(), key=_sort_key)
             if sum(v.values()) >= args.min_users]

    if not items:
        log.warning("No label classes above min-users=%d. Writing an empty figure for provenance.", args.min_users)

    labels = [k for k, _ in items]
    counts = [[v[t] for t in _TIER_ORDER] for _, v in items]
    totals = [sum(c) for c in counts]

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np

    arr = np.array(counts, dtype=float) if counts else np.zeros((0, len(_TIER_ORDER)))
    pct = np.zeros_like(arr)
    for i, t in enumerate(totals):
        if t > 0:
            pct[i] = arr[i] / t * 100.0

    fig, ax = plt.subplots(figsize=(max(7, 0.9 * len(labels) + 3), 5))
    bottom = np.zeros(len(labels))
    x = np.arange(len(labels))
    for ti, tier in enumerate(_TIER_ORDER):
        vals = pct[:, ti] if pct.size else np.zeros(len(labels))
        ax.bar(x, vals, bottom=bottom, label=tier, color=_TIER_COLORS[tier], edgecolor="white", linewidth=0.5)
        bottom += vals

    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=30, ha="right", fontsize=9)
    ax.set_ylabel("Share of users per label (%)")
    ax.set_ylim(0, 100)
    ax.set_title("Figure 3 — Risk-tier distribution per user label")
    ax.legend(loc="upper right", framealpha=0.9, fontsize=8, title="Risk tier")
    for i, t in enumerate(totals):
        ax.text(i, 101, f"n={t}", ha="center", fontsize=7, color="#666")
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    prov = Provenance.capture(
        artifact="fig3_risk_tiers",
        sources={
            "label_classes_plotted": len(labels),
            "total_users": int(sum(totals)),
        },
        min_users=args.min_users,
    )
    fig.text(0.02, 0.01, prov.subtitle, fontsize=7, color="#666")
    fig.tight_layout(rect=(0, 0.04, 1, 1))

    out_dir = resolve_outputs_dir()
    png = out_dir / "fig3_risk_tiers.png"
    pdf = out_dir / "fig3_risk_tiers.pdf"
    fig.savefig(png, dpi=200)
    fig.savefig(pdf)
    prov.write_manifest(out_dir)
    plt.close(fig)

    log.info("Wrote %s and %s", png, pdf)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
