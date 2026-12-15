"""Table 1 — inter-annotator agreement (IAA).

Computes:

* **Cohen's κ** for every reviewer *pair* on the set of users both of
  them labeled.
* **Fleiss's κ** across all reviewers jointly, on the set of users that
  *every* reviewer labeled at least once.

Both statistics read from ``user_label_rounds_<suffix>`` (see migration
``003_add_label_rounds.py``). Consensus labels in ``user_labels_<suffix>``
are intentionally *not* used here — they are the protocol's *output*
and would short-circuit the agreement calculation.

Outputs
-------
* ``paper/outputs/iaa.json`` — machine-readable: per-pair κ, Fleiss's κ,
  row counts, the reviewer roster.
* ``paper/outputs/table1_iaa.tex`` — LaTeX booktabs table paired with
  ``iaa.json``; safe to ``\input{}`` into the paper.

Usage
-----
    python paper/notebooks/compute_iaa.py [--fixture] [--round 1]

Passing ``--round`` restricts to a single labeling round (protocol
round 1 is typically the unblinded pilot, round 2 the blinded main
pass).
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
from collections import defaultdict
from itertools import combinations
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _provenance import Provenance, resolve_outputs_dir  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("table1_iaa")


def _cohens_kappa(a: list[str], b: list[str]) -> float:
    """Cohen's κ on two equal-length categorical lists.

    Returns ``nan`` when either rater is constant (no variance → κ is
    undefined). We deliberately do not raise — the table writer renders
    ``—`` for NaN cells so reviewers see where the protocol under-sampled.
    """
    if not a or len(a) != len(b):
        return float("nan")
    labels = sorted({*a, *b})
    n = len(a)
    po = sum(1 for x, y in zip(a, b) if x == y) / n
    pa = {lbl: a.count(lbl) / n for lbl in labels}
    pb = {lbl: b.count(lbl) / n for lbl in labels}
    pe = sum(pa[l] * pb[l] for l in labels)
    if pe >= 1.0 - 1e-12:
        return float("nan")
    return (po - pe) / (1.0 - pe)


def _fleiss_kappa(rows: list[list[int]]) -> float:
    """Fleiss's κ given a subjects×categories count matrix.

    Each row sums to the *same* number of raters. Returns ``nan`` when
    fewer than two categories have any nonzero count.
    """
    if not rows:
        return float("nan")
    n = sum(rows[0])
    if n < 2:
        return float("nan")
    N = len(rows)
    k = len(rows[0])
    totals = [0] * k
    for r in rows:
        for j in range(k):
            totals[j] += r[j]
    grand = sum(totals)
    if grand == 0:
        return float("nan")
    p_j = [t / grand for t in totals]
    P_i = []
    for r in rows:
        s = sum(c * (c - 1) for c in r)
        P_i.append(s / (n * (n - 1)) if n > 1 else 0.0)
    P_bar = sum(P_i) / N
    P_e = sum(p * p for p in p_j)
    if P_e >= 1.0 - 1e-12:
        return float("nan")
    return (P_bar - P_e) / (1.0 - P_e)


def _load(round_filter: int | None) -> dict[str, dict[str, str]]:
    """Return ``{reviewer: {username: label}}`` for one round (or all)."""
    from sqlalchemy import text
    from api.db import get_engine, get_suffix

    suffix = get_suffix()
    tbl = f"user_label_rounds_{suffix}"
    eng = get_engine()
    out: dict[str, dict[str, str]] = defaultdict(dict)
    with eng.connect() as conn:
        if round_filter is None:
            rows = conn.execute(text(
                f"SELECT username, reviewer, label, round, assigned_at "
                f"FROM `{tbl}`"
            )).fetchall()
        else:
            rows = conn.execute(text(
                f"SELECT username, reviewer, label, round, assigned_at "
                f"FROM `{tbl}` WHERE round = :r"
            ), {"r": round_filter}).fetchall()
    for uname, reviewer, label, _round, _ts in rows:
        if not uname or not reviewer:
            continue
        out[reviewer][uname] = str(label) if label else "unknown"
    return dict(out)


def _fmt(x: float) -> str:
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "—"
    return f"{x:.3f}"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--fixture", action="store_true",
                    help="No-op today — script always reads from DB.")
    ap.add_argument("--round", type=int, default=None,
                    help="Restrict to a single labeling round (omit to pool all).")
    args = ap.parse_args()

    reviewers_to_labels = _load(args.round)
    reviewers = sorted(reviewers_to_labels)
    log.info("Loaded %d reviewers with labels: %s", len(reviewers), reviewers)

    # Pairwise Cohen's κ.
    pair_results: list[dict] = []
    for r1, r2 in combinations(reviewers, 2):
        shared = sorted(set(reviewers_to_labels[r1]) & set(reviewers_to_labels[r2]))
        a = [reviewers_to_labels[r1][u] for u in shared]
        b = [reviewers_to_labels[r2][u] for u in shared]
        kappa = _cohens_kappa(a, b) if shared else float("nan")
        pair_results.append({
            "reviewer_a": r1,
            "reviewer_b": r2,
            "n_shared": len(shared),
            "cohens_kappa": kappa,
        })
        log.info("  Cohen κ %s ↔ %s (n=%d): %s", r1, r2, len(shared), _fmt(kappa))

    # Fleiss's κ on users every reviewer labeled.
    common = None
    for r in reviewers:
        labeled = set(reviewers_to_labels[r])
        common = labeled if common is None else common & labeled
    common = sorted(common or [])
    fleiss = float("nan")
    fleiss_n = 0
    if common and len(reviewers) >= 2:
        categories = sorted({reviewers_to_labels[r][u] for r in reviewers for u in common})
        cat_idx = {c: i for i, c in enumerate(categories)}
        matrix: list[list[int]] = []
        for u in common:
            row = [0] * len(categories)
            for r in reviewers:
                row[cat_idx[reviewers_to_labels[r][u]]] += 1
            matrix.append(row)
        fleiss = _fleiss_kappa(matrix)
        fleiss_n = len(common)
        log.info("Fleiss κ on %d unanimously-labeled users: %s", fleiss_n, _fmt(fleiss))
    else:
        log.warning("Not enough overlap across reviewers for Fleiss κ (common=%d, reviewers=%d).",
                    len(common), len(reviewers))

    prov = Provenance.capture(
        artifact="table1_iaa",
        sources={
            "reviewers": len(reviewers),
            "pairs_computed": len(pair_results),
            "fleiss_subjects": fleiss_n,
        },
        round=args.round if args.round is not None else "all",
    )

    out_dir = resolve_outputs_dir()
    json_path = out_dir / "iaa.json"
    json_path.write_text(json.dumps({
        "round": args.round,
        "reviewers": reviewers,
        "pairwise": pair_results,
        "fleiss_kappa": fleiss,
        "fleiss_n_subjects": fleiss_n,
        "provenance": prov.to_dict(),
    }, indent=2, sort_keys=True, default=lambda v: None if isinstance(v, float) and math.isnan(v) else v))

    # LaTeX table.
    lines: list[str] = []
    lines.append(prov.latex_header_comment())
    lines.append("\\begin{tabular}{llrr}")
    lines.append("\\toprule")
    lines.append("Reviewer A & Reviewer B & $n$ shared & Cohen's $\\kappa$ \\\\")
    lines.append("\\midrule")
    for row in pair_results:
        lines.append(
            f"{row['reviewer_a']} & {row['reviewer_b']} & {row['n_shared']} & {_fmt(row['cohens_kappa'])} \\\\"
        )
    lines.append("\\midrule")
    lines.append(f"\\multicolumn{{3}}{{l}}{{Fleiss's $\\kappa$ (n={fleiss_n})}} & {_fmt(fleiss)} \\\\")
    lines.append("\\bottomrule")
    lines.append("\\end{tabular}")
    tex_path = out_dir / "table1_iaa.tex"
    tex_path.write_text("\n".join(lines) + "\n")
    prov.write_manifest(out_dir)

    log.info("Wrote %s and %s", json_path, tex_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
