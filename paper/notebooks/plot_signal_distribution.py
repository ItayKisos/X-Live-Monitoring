"""Figure 2 — distribution of suspicion signals.

Produces a horizontal bar chart of how often each of the 18
``_SIGNAL_WEIGHTS`` signals triggers across monitored users. The paper
cites this to justify the weight scheme in ``signal-weights.md``.

Data source
-----------
Prefers the live API (``GET /api/suspicious``). Falls back to reading
directly from the database through ``api.db`` when the API is
unreachable or when ``--fixture`` is passed (fixture loaded into the
configured DB).

Outputs
-------
* ``paper/outputs/fig2_signal_distribution.png``
* ``paper/outputs/fig2_signal_distribution.pdf``
* ``paper/outputs/fig2_signal_distribution.provenance.json``

Usage
-----
    python paper/notebooks/plot_signal_distribution.py [--fixture] [--api URL]
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _provenance import Provenance, resolve_outputs_dir  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("fig2")


def _fetch_via_api(api_url: str) -> tuple[list[str], int]:
    """Collect triggered_signals across all users from the live API.

    Returns (flat list of triggered signal names, total users scanned).
    """
    import urllib.request
    import urllib.error
    import json

    log.info("Fetching /api/suspicious from %s", api_url)
    with urllib.request.urlopen(f"{api_url.rstrip('/')}/api/suspicious", timeout=30) as resp:
        payload = json.loads(resp.read().decode())

    # The endpoint returns aggregated category counts, not per-user
    # triggers. Prefer the users → triggered_signals sub-list when
    # present; fall back to per-signal user lists.
    flat: list[str] = []
    users_total = 0
    if isinstance(payload, dict) and isinstance(payload.get("users"), list):
        for u in payload["users"]:
            users_total += 1
            for s in u.get("triggered_signals") or []:
                flat.append(s)
    else:
        for key, val in (payload or {}).items():
            if isinstance(val, dict) and isinstance(val.get("users"), list):
                flat.extend([key] * len(val["users"]))
        users_total = len({u for v in payload.values()
                           if isinstance(v, dict) and isinstance(v.get("users"), list)
                           for u in v["users"]})
    return flat, users_total


def _fetch_via_db() -> tuple[list[str], int]:
    """Read ``_SIGNAL_WEIGHTS`` triggers from ``user_features_<suffix>``.

    The live scoring loop persists per-user ``signal_<name>`` feature
    rows. We count one trigger per (user, signal) pair.
    """
    from sqlalchemy import text
    from api.db import get_engine, get_suffix

    suffix = get_suffix()
    eng = get_engine()
    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT DISTINCT username, feature_name FROM `user_features_{suffix}` "
            f"WHERE feature_name LIKE 'signal_%%'"
        )).fetchall()
    flat = [r[1].replace("signal_", "") for r in rows if r[1]]
    users_total = len({r[0] for r in rows})
    return flat, users_total


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--api", default=os.environ.get("PAPER_API_URL", "http://localhost:8000"))
    ap.add_argument("--fixture", action="store_true", help="Force DB path (no API round-trip).")
    ap.add_argument("--min-weight", type=int, default=0,
                    help="Only plot signals with weight >= this value.")
    args = ap.parse_args()

    from api.main import _SIGNAL_WEIGHTS

    triggered: list[str]
    users_total: int
    if args.fixture:
        triggered, users_total = _fetch_via_db()
    else:
        try:
            triggered, users_total = _fetch_via_api(args.api)
            if not triggered:
                log.info("API returned no per-user triggers; falling back to DB.")
                triggered, users_total = _fetch_via_db()
        except Exception as exc:  # pragma: no cover
            log.warning("API fetch failed (%s); falling back to DB.", exc)
            triggered, users_total = _fetch_via_db()

    counts = Counter(triggered)
    signals = [s for s in _SIGNAL_WEIGHTS if counts.get(s, 0) > 0 or _SIGNAL_WEIGHTS[s] >= args.min_weight]
    signals.sort(key=lambda s: counts.get(s, 0))

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    colors = []
    for s in signals:
        w = _SIGNAL_WEIGHTS[s]
        if w >= 15:
            colors.append("#d62728")  # red — high
        elif w >= 8:
            colors.append("#ff7f0e")  # orange — medium
        else:
            colors.append("#2ca02c")  # green — low

    fig, ax = plt.subplots(figsize=(9, max(4, 0.35 * len(signals))))
    y = list(range(len(signals)))
    vals = [counts.get(s, 0) for s in signals]
    ax.barh(y, vals, color=colors)
    ax.set_yticks(y)
    ax.set_yticklabels([f"{s} (w={_SIGNAL_WEIGHTS[s]})" for s in signals], fontsize=9)
    ax.set_xlabel("Users triggering this signal")
    ax.set_title("Figure 2 — Distribution of suspicion signals across monitored users")
    for i, v in enumerate(vals):
        if v > 0:
            ax.text(v, i, f" {v}", va="center", fontsize=8)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    prov = Provenance.capture(
        artifact="fig2_signal_distribution",
        sources={
            "users_with_triggers": users_total,
            "total_trigger_events": len(triggered),
            "signals_plotted": len(signals),
        },
    )
    fig.text(0.02, 0.01, prov.subtitle, fontsize=7, color="#666")
    fig.tight_layout(rect=(0, 0.03, 1, 1))

    out_dir = resolve_outputs_dir()
    png = out_dir / "fig2_signal_distribution.png"
    pdf = out_dir / "fig2_signal_distribution.pdf"
    fig.savefig(png, dpi=200)
    fig.savefig(pdf)
    prov.write_manifest(out_dir)
    plt.close(fig)

    log.info("Wrote %s and %s", png, pdf)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
