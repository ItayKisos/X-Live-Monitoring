"""Table 3 — signal-ablation ranking stability.

For every signal $s$ in ``_SIGNAL_WEIGHTS`` we rerun the user ranking
with $s$ dropped from the score (``/api/suspicious?drop_signal=s``) and
report Kendall's $\\tau$ against the baseline ranking plus the number of
users whose risk-tier changed. Low $\\tau$ or many tier-shifts means the
signal is load-bearing; near-1 $\\tau$ and zero shifts means it is
redundant with the rest of the set.

Outputs
-------
* ``paper/outputs/table3_ablation.csv``
* ``paper/outputs/table3_ablation.tex``
* ``paper/outputs/table3_ablation.provenance.json``

Usage
-----
    python paper/notebooks/ablation_signals.py [--fixture]

The script reads directly from the DB rather than the live API so it
works against a fixture-loaded throwaway database. The scoring logic is
reused from ``api.main._bot_score_and_tier`` so the ablation stays in
lock-step with the endpoint.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import sys
from collections import defaultdict
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _provenance import Provenance, resolve_outputs_dir  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("table3_ablation")


def _load_triggers() -> dict[str, list[str]]:
    """Return ``{username: [triggered_signals]}`` from ``user_features_<suffix>``."""
    from sqlalchemy import text
    from api.db import get_engine, get_suffix

    suffix = get_suffix()
    eng = get_engine()
    out: dict[str, list[str]] = defaultdict(list)
    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT username, feature_name FROM `user_features_{suffix}` "
            f"WHERE feature_name LIKE 'signal_%%'"
        )).fetchall()
    for uname, feat in rows:
        if uname and feat:
            out[str(uname)].append(str(feat).replace("signal_", ""))
    return dict(out)


def _kendall_tau(a: list[float], b: list[float]) -> float:
    """Kendall's τ-b on two equal-length numeric lists.

    O(n²) implementation. That's fine for our user counts (low
    thousands); if it ever matters, swap to scipy.stats.kendalltau.
    """
    n = len(a)
    if n < 2 or len(b) != n:
        return float("nan")
    concordant = discordant = ties_a = ties_b = 0
    for i in range(n):
        for j in range(i + 1, n):
            da = a[i] - a[j]
            db = b[i] - b[j]
            if da == 0 and db == 0:
                ties_a += 1
                ties_b += 1
                continue
            if da == 0:
                ties_a += 1
                continue
            if db == 0:
                ties_b += 1
                continue
            if (da > 0 and db > 0) or (da < 0 and db < 0):
                concordant += 1
            else:
                discordant += 1
    n0 = n * (n - 1) / 2
    denom = math.sqrt((n0 - ties_a) * (n0 - ties_b))
    if denom == 0:
        return float("nan")
    return (concordant - discordant) / denom


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--fixture", action="store_true",
                    help="No-op today — script always reads from DB.")
    args = ap.parse_args()

    from api.main import _SIGNAL_WEIGHTS, _bot_score_and_tier

    triggers = _load_triggers()
    if not triggers:
        log.warning("No users with triggered signals found; writing empty table for provenance.")
    usernames = sorted(triggers)
    log.info("Loaded %d users, %d signals.", len(usernames), len(_SIGNAL_WEIGHTS))

    # Baseline scores + tiers.
    baseline_scores = [_bot_score_and_tier(triggers[u])[0] for u in usernames]
    baseline_tiers = [_bot_score_and_tier(triggers[u])[1] for u in usernames]

    rows = []
    for signal in sorted(_SIGNAL_WEIGHTS):
        scores = []
        tiers = []
        affected = 0
        tier_shifts = 0
        for u, b_score, b_tier in zip(usernames, baseline_scores, baseline_tiers):
            new_score, new_tier = _bot_score_and_tier(triggers[u], drop_signal=signal)
            scores.append(new_score)
            tiers.append(new_tier)
            if signal in triggers[u]:
                affected += 1
            if new_tier != b_tier:
                tier_shifts += 1
        tau = _kendall_tau([float(x) for x in baseline_scores], [float(x) for x in scores])
        rows.append({
            "signal": signal,
            "weight": _SIGNAL_WEIGHTS[signal],
            "users_triggered": affected,
            "tier_shifts": tier_shifts,
            "kendall_tau_vs_baseline": tau,
        })
        log.info("  %-30s w=%-2d  triggered=%-4d  tier_shifts=%-4d  τ=%.4f",
                 signal, _SIGNAL_WEIGHTS[signal], affected, tier_shifts,
                 tau if not math.isnan(tau) else 1.0)

    prov = Provenance.capture(
        artifact="table3_ablation",
        sources={
            "users": len(usernames),
            "signals": len(_SIGNAL_WEIGHTS),
        },
    )

    out_dir = resolve_outputs_dir()
    # CSV
    csv_path = out_dir / "table3_ablation.csv"
    with csv_path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["signal", "weight", "users_triggered", "tier_shifts", "kendall_tau_vs_baseline"])
        w.writeheader()
        for row in rows:
            w.writerow({**row, "kendall_tau_vs_baseline": "" if math.isnan(row["kendall_tau_vs_baseline"]) else f"{row['kendall_tau_vs_baseline']:.4f}"})

    # LaTeX
    def _fmt_tau(x: float) -> str:
        return "—" if math.isnan(x) else f"{x:.3f}"

    lines: list[str] = [prov.latex_header_comment(),
                        "\\begin{tabular}{lrrrr}",
                        "\\toprule",
                        "Signal dropped & Weight & Users triggered & Tier shifts & Kendall $\\tau$ \\\\",
                        "\\midrule"]
    for row in sorted(rows, key=lambda r: (-r["weight"], r["signal"])):
        escaped = row["signal"].replace("_", "\\_")
        lines.append(
            f"\\texttt{{{escaped}}} & "
            f"{row['weight']} & {row['users_triggered']} & {row['tier_shifts']} & "
            f"{_fmt_tau(row['kendall_tau_vs_baseline'])} \\\\"
        )
    lines.append("\\bottomrule")
    lines.append("\\end{tabular}")
    tex_path = out_dir / "table3_ablation.tex"
    tex_path.write_text("\n".join(lines) + "\n")

    # JSON dump for notebook consumers.
    json_path = out_dir / "table3_ablation.json"
    json_path.write_text(json.dumps({
        "rows": rows,
        "provenance": prov.to_dict(),
    }, indent=2, sort_keys=True, default=lambda v: None if isinstance(v, float) and math.isnan(v) else v))
    prov.write_manifest(out_dir)

    log.info("Wrote %s, %s, %s", csv_path, tex_path, json_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
