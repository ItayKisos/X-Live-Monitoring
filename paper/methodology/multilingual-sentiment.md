# Multilingual sentiment — plan & status

## Motivation

The live pipeline uses `pysentimiento` (English sentiment/emotion/hate)
with a `googletrans` fallback for non-Latin scripts (Hebrew/Arabic). For
most of the corpus this means the primary sentiment signal is computed
on machine-translated text, which is:

1. **Lossy** — negation, sarcasm, and culturally-specific intensifiers are
   mangled by Google Translate.
2. **Latency-sensitive** — translation failures bottleneck scraper cycles.
3. **Un-citable without qualification** — "pysentimiento on translated
   text" is acceptable as an operational signal but needs a native
   multilingual baseline to be a supportable paper methodology.

## Target models (paper-readiness scope)

For the paper we compare two models head-to-head on the **same** tweets:

| Model                                               | Languages | Role in the paper                                        |
| --------------------------------------------------- | --------- | -------------------------------------------------------- |
| `pysentimiento` + `googletrans`                     | EN (via translation) | Primary live signal — `tweet_sentiment_<suffix>`.         |
| `cardiffnlp/twitter-xlm-roberta-base-sentiment`     | 100+ (native) | Secondary reference signal — `tweet_sentiment_alt_<suffix>`. |

Both are public, off-the-shelf (no fine-tuning), and pinned via
`requirements.txt`. This is the minimum comparison needed to produce the
sentiment-agreement table (Table 4).

Explicitly **out of scope** for this round: AlephBERT, CAMeLBERT/AraBERT,
fine-tuned classifier heads, and a Hebrew/Arabic labeled evaluation set.
Those belong to a full multilingual push (1–2 weeks of work) and are
deferred until after the paper's first submission.

## Data model

| Table                             | Model                                                      | Notes                                                   |
| --------------------------------- | ---------------------------------------------------------- | ------------------------------------------------------- |
| `tweet_sentiment_<suffix>`        | pysentimiento (via `googletrans` for non-English)          | Columns include `translated_text`, `source_lang`.        |
| `tweet_sentiment_alt_<suffix>`    | XLM-R (`cardiffnlp/twitter-xlm-roberta-base-sentiment`)    | Created by migration `004_add_sentiment_alt.py`. One row per (tweet_id, model_used). |

Shared schema in the alt table: `tweet_id PK`, `model_used`,
`model_version`, `compound_score` (positive − negative), `label`
(negative | neutral | positive), `scored_at`. Convention matches the
primary table so Table 4 can line rows up directly.

## Pipeline

1. **Live**: scraper writes the primary sentiment row for every tweet
   into `tweet_sentiment_<suffix>` — unchanged.
2. **Paper sample**: `scripts/rescore_sentiment.py --model xlmr` pulls a
   stratified 2000-tweet sample from `tweet_sentiment_<suffix>` by
   `source_lang`, joins to `tweets_users_posts_<suffix>` for raw text,
   scores with XLM-R (no translation), writes to
   `tweet_sentiment_alt_<suffix>`. The script is idempotent — rerunning
   skips already-scored tweets unless `--force` is passed.
3. **Report**: `paper/notebooks/sentiment_agreement.py` joins the two
   tables on `tweet_id`, computes the confusion matrix, per-language
   agreement rate, Cohen's κ, and per-class F1, and writes
   `paper/outputs/table4_sentiment_agreement.{csv,tex}`.

## Status

- [x] Schema for the alt track (`tweet_sentiment_alt_<suffix>`, migration
      `004_add_sentiment_alt.py`).
- [x] XLM-R wrapper (`src/nlp/sentiment_xlmr.py`) — native, no translation
      layer, returns 3-class + compound score.
- [x] Parallel run on a stratified sample
      (`scripts/rescore_sentiment.py`).
- [ ] Agreement table (`paper/notebooks/sentiment_agreement.py`).
- [ ] AlephBERT / CAMeLBERT head-to-head on a Hebrew/Arabic labeled eval
      set — deferred past this round.

## Why AlephBERT/CAMeLBERT remain deferred

Building native Hebrew/Arabic models into the pipeline properly means:
(a) constructing a labeled eval set for each language (hours of
annotation per language), (b) picking a fine-tuning or zero-shot
strategy per model, (c) a retro-labeling pass over existing tweets. We
intentionally scoped this paper's multilingual claim to
"pysentimiento-translated vs native XLM-R agreement" so the figure we
publish is honest and reproducible from today's repo state. The bigger
comparison can land in a follow-up paper without breaking anything in
this one.

## What the paper can claim, today

> "Primary sentiment scoring on translated text agrees with native
> multilingual XLM-R at κ = <value>, with the largest divergence in
> <language>. We flag figures that depend on sentiment with this
> caveat."

That is a paragraph a reviewer can defend. It is also reproducible with
a single `make -C paper table4`.
