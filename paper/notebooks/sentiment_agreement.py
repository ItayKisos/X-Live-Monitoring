"""Table 4 — sentiment-model agreement (pysentimiento vs XLM-R).

Joins ``tweet_sentiment_<suffix>`` (primary: pysentimiento on translated
text) with ``tweet_sentiment_alt_<suffix>`` (XLM-R native multilingual,
populated by ``scripts/rescore_sentiment.py``) on ``tweet_id``. For each
row we compare the 3-class label (negative / neutral / positive).

Outputs
-------
* ``paper/outputs/table4_sentiment_agreement.csv``
* ``paper/outputs/table4_sentiment_agreement.tex``
* ``paper/outputs/table4_sentiment_agreement.json`` (confusion matrices
  per language, plus overall)
* ``paper/outputs/table4_sentiment_agreement.provenance.json``

Per-language rows report: ``n`` (overlap), agreement rate, Cohen's κ,
per-class F1 on negative/neutral/positive. Overall row is the union.

Usage
-----
    python paper/notebooks/sentiment_agreement.py [--fixture]
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _provenance import Provenance, resolve_outputs_dir  # noqa: E402

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("table4_sentiment_agreement")

CLASSES = ("negative", "neutral", "positive")


def _cohens_kappa(a: list[str], b: list[str], classes: tuple[str, ...] = CLASSES) -> float:
    if not a or len(a) != len(b):
        return float("nan")
    n = len(a)
    po = sum(1 for x, y in zip(a, b) if x == y) / n
    ca = Counter(a)
    cb = Counter(b)
    pe = sum((ca[c] / n) * (cb[c] / n) for c in classes)
    if pe >= 1.0 - 1e-12:
        return float("nan")
    return (po - pe) / (1.0 - pe)


def _per_class_f1(a: list[str], b: list[str]) -> dict[str, float]:
    """Treating ``a`` as gold (pysentimiento) and ``b`` as pred (XLM-R).

    We report F1 per class so reviewers see which category disagrees.
    """
    out: dict[str, float] = {}
    for c in CLASSES:
        tp = sum(1 for x, y in zip(a, b) if x == c and y == c)
        fp = sum(1 for x, y in zip(a, b) if x != c and y == c)
        fn = sum(1 for x, y in zip(a, b) if x == c and y != c)
        if tp + fp == 0 or tp + fn == 0:
            out[c] = float("nan")
            continue
        prec = tp / (tp + fp)
        rec = tp / (tp + fn)
        out[c] = 0.0 if prec + rec == 0 else 2 * prec * rec / (prec + rec)
    return out


def _load_pairs() -> list[tuple[int, str, str, str]]:
    """Return ``[(tweet_id, lang, primary_label, alt_label)]`` pairs."""
    from sqlalchemy import text
    from api.db import get_engine, get_suffix

    suffix = get_suffix()
    prim = f"tweet_sentiment_{suffix}"
    alt = f"tweet_sentiment_alt_{suffix}"
    eng = get_engine()
    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT p.tweet_id, "
            f"       COALESCE(p.source_lang, 'unknown') AS lang, "
            f"       p.label AS primary_label, "
            f"       a.label AS alt_label "
            f"FROM `{prim}` p "
            f"INNER JOIN `{alt}` a ON a.tweet_id = p.tweet_id "
            f"WHERE p.label IN ('negative', 'neutral', 'positive') "
            f"  AND a.label IN ('negative', 'neutral', 'positive')"
        )).fetchall()
    return [(int(r[0]), str(r[1]), str(r[2]), str(r[3])) for r in rows]


def _fmt(x: float) -> str:
    return "—" if (x is None or (isinstance(x, float) and math.isnan(x))) else f"{x:.3f}"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--fixture", action="store_true",
                    help="No-op today — script always reads from DB.")
    ap.add_argument("--min-lang-n", type=int, default=30,
                    help="Minimum overlap to report a language row.")
    args = ap.parse_args()

    pairs = _load_pairs()
    log.info("Loaded %d tweets scored by both models.", len(pairs))
    if not pairs:
        log.warning(
            "No overlap between tweet_sentiment_<suffix> and tweet_sentiment_alt_<suffix>. "
            "Did you run scripts/rescore_sentiment.py?"
        )

    by_lang: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for _tid, lang, a, b in pairs:
        by_lang[lang].append((a, b))

    confusion: dict[str, dict[str, dict[str, int]]] = {}
    rows: list[dict] = []
    # Per-language rows sorted by overlap size.
    for lang in sorted(by_lang, key=lambda lk: (-len(by_lang[lk]), lk)):
        data = by_lang[lang]
        if len(data) < args.min_lang_n:
            continue
        a = [x[0] for x in data]
        b = [x[1] for x in data]
        n = len(data)
        agree = sum(1 for x, y in data if x == y) / n
        kappa = _cohens_kappa(a, b)
        f1 = _per_class_f1(a, b)
        conf = {c: {d: 0 for d in CLASSES} for c in CLASSES}
        for x, y in data:
            if x in conf and y in conf[x]:
                conf[x][y] += 1
        confusion[lang] = conf
        rows.append({
            "language": lang,
            "n": n,
            "agreement": agree,
            "cohens_kappa": kappa,
            "f1_negative": f1["negative"],
            "f1_neutral": f1["neutral"],
            "f1_positive": f1["positive"],
        })
        log.info("  %-8s n=%-4d  agree=%.3f  κ=%s",
                 lang, n, agree, _fmt(kappa))

    # Overall row.
    if pairs:
        a_all = [x[2] for x in pairs]
        b_all = [x[3] for x in pairs]
        n = len(pairs)
        agree = sum(1 for x, y in zip(a_all, b_all) if x == y) / n
        kappa = _cohens_kappa(a_all, b_all)
        f1 = _per_class_f1(a_all, b_all)
        overall_conf = {c: {d: 0 for d in CLASSES} for c in CLASSES}
        for x, y in zip(a_all, b_all):
            if x in overall_conf and y in overall_conf[x]:
                overall_conf[x][y] += 1
        confusion["__all__"] = overall_conf
        rows.append({
            "language": "overall",
            "n": n,
            "agreement": agree,
            "cohens_kappa": kappa,
            "f1_negative": f1["negative"],
            "f1_neutral": f1["neutral"],
            "f1_positive": f1["positive"],
        })

    prov = Provenance.capture(
        artifact="table4_sentiment_agreement",
        sources={
            "overlap_tweets": len(pairs),
            "languages": len(by_lang),
            "languages_reported": len([r for r in rows if r["language"] != "overall"]),
        },
        primary_model="pysentimiento",
        alt_model="cardiffnlp/twitter-xlm-roberta-base-sentiment",
        min_lang_n=args.min_lang_n,
    )

    out_dir = resolve_outputs_dir()
    csv_path = out_dir / "table4_sentiment_agreement.csv"
    with csv_path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["language", "n", "agreement", "cohens_kappa",
                                          "f1_negative", "f1_neutral", "f1_positive"])
        w.writeheader()
        for row in rows:
            w.writerow({
                "language": row["language"],
                "n": row["n"],
                "agreement": f"{row['agreement']:.4f}",
                "cohens_kappa": "" if math.isnan(row["cohens_kappa"]) else f"{row['cohens_kappa']:.4f}",
                "f1_negative": "" if math.isnan(row["f1_negative"]) else f"{row['f1_negative']:.4f}",
                "f1_neutral": "" if math.isnan(row["f1_neutral"]) else f"{row['f1_neutral']:.4f}",
                "f1_positive": "" if math.isnan(row["f1_positive"]) else f"{row['f1_positive']:.4f}",
            })

    # LaTeX
    lines: list[str] = [prov.latex_header_comment(),
                        "\\begin{tabular}{lrrrrrr}",
                        "\\toprule",
                        "Language & $n$ & Agree & $\\kappa$ & $F_1$ neg & $F_1$ neu & $F_1$ pos \\\\",
                        "\\midrule"]
    for row in rows:
        if row["language"] == "overall":
            lines.append("\\midrule")
        lines.append(
            f"{row['language']} & {row['n']} & {row['agreement']:.3f} & "
            f"{_fmt(row['cohens_kappa'])} & "
            f"{_fmt(row['f1_negative'])} & {_fmt(row['f1_neutral'])} & {_fmt(row['f1_positive'])} \\\\"
        )
    lines.append("\\bottomrule")
    lines.append("\\end{tabular}")
    tex_path = out_dir / "table4_sentiment_agreement.tex"
    tex_path.write_text("\n".join(lines) + "\n")

    json_path = out_dir / "table4_sentiment_agreement.json"
    json_path.write_text(json.dumps({
        "rows": rows,
        "confusion": confusion,
        "provenance": prov.to_dict(),
    }, indent=2, sort_keys=True, default=lambda v: None if isinstance(v, float) and math.isnan(v) else v))
    prov.write_manifest(out_dir)

    log.info("Wrote %s, %s, %s", csv_path, tex_path, json_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
