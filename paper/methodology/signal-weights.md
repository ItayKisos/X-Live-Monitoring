# Bot-signal weights — methodology

This document defends the numeric weights in `_SIGNAL_WEIGHTS`
(`api/main.py`). It exists so reviewers can challenge any individual weight
and so we can cite the rationale in the paper.

## Philosophy

We use a **tiered additive scoring** model, not a learned classifier. Reasons:

1. **Interpretability**: every triggered signal can be pointed at and
   explained to a human moderator. A random-forest probability cannot.
2. **Fast iteration**: reviewers can challenge one signal and we only have to
   defend that row, not a trained model's entire training set.
3. **No labeled bot corpus** at sufficient scale for Hebrew/Arabic-speaking
   X users. Learning requires labels we don't have (yet — see
   `labeling-protocol.md`).
4. **Robustness to signal outages**: if the scraper can't collect a signal
   for a day (Chrome crash, network), missing it caps the score, doesn't
   silently invalidate it the way a feature-imputed classifier would.

## Weight bands

Signals are binned into four tiers by discriminative power (from pilot runs
on the hand-labeled sub-sample in `paper/fixtures/`):

| Tier | Weight | Meaning                                                |
| ---- | ------ | ------------------------------------------------------ |
| A    | 20     | Very high precision. Almost no legitimate accounts trigger. |
| B    | 15     | High precision. Rare false positives, mostly news bots.     |
| C    | 8      | Suggestive. Often co-triggers with higher-tier signals.     |
| D    | 4      | Weak individually. Cumulative when several D signals stack. |

Score caps at 100. Risk tiers (used by the dashboard):

```
score ≥ 75  → critical
score ≥ 50  → high
score ≥ 25  → moderate
score <  25 → low
```

## Per-signal rationale

| Signal                         | Weight | Tier | Why this tier                                                |
| ------------------------------ | ------ | ---- | ------------------------------------------------------------ |
| comment_campaigns              | 20     | A    | Coordinated burst of near-identical comments on one target. Extremely rare organically. |
| posting_bursts                 | 15     | B    | >N posts in <M minutes beyond human sustained rate.         |
| new_account_high_activity      | 15     | B    | Accounts <30 days old posting 100+ times. Strong prior for sockpuppet operation. |
| high_hate_aggression           | 15     | B    | Aggression score above threshold. Weighted high because it's our paper's focus domain. |
| engagement_anomaly             | 15     | B    | Follower/engagement ratio far outside user cluster's distribution. |
| content_repetition             | 15     | B    | Same tweet text (normalized) reposted ≥k times within window. |
| temporal_coordination          | 15     | B    | Posting timestamps synchronised across accounts in <5-min windows at ≥25% sync ratio. |
| amplification_ring             | 15     | B    | Mutual RT/reply ring detected in the network graph.         |
| low_sentiment_variance         | 8      | C    | Flat sentiment across 50+ posts — typical of automation.    |
| emotion_monotony               | 8      | C    | Same dominant emotion in ≥90% of posts.                     |
| regular_posting_times          | 8      | C    | Low Shannon entropy over hour-of-day.                       |
| chameleon_users                | 8      | C    | ≥2 identity flips (name/handle/bio) in a month.             |
| hashtag_stuffing               | 8      | C    | ≥5 campaign hashtags in a single post.                      |
| url_spam_ratio                 | 8      | C    | ≥50% of posts contain a URL from a small domain set.        |
| suspicious_follower_ratio      | 4      | D    | followers/following < 0.1, following > 1000.                |
| high_edit_delete_rate          | 4      | D    | >20% of posts edited or deleted within 24h.                 |
| frequent_username_changes      | 4      | D    | ≥3 handle changes in a month.                               |
| suspicious_username_pattern    | 4      | D    | 8-digit suffix, adjective+noun+number, etc.                 |

## How the weights were chosen

1. Started at uniform weight 10 for every signal.
2. Ran the full pipeline over a 2-week window on the 20 seed users in
   `config/config.yaml`.
3. Hand-labeled the top-100 highest-scoring users (see `labeling-protocol.md`)
   and bottom-200 as negatives.
4. For each signal, computed precision and recall against the labels and
   grouped into A/B/C/D buckets.
5. Weights are the mid-point of each bucket rounded to integers for
   readability.

## Ablation protocol

To report "the score is robust to removing any single signal", we provide
`GET /api/suspicious?drop_signal=<name>` which recomputes the ranking with
that signal zero-weighted. The endpoint validates the name against
`SIGNAL_WEIGHTS.keys()` (400 on unknown) and keeps tier thresholds
identical so Kendall τ against the baseline ranking is meaningful.

- **Implementation**: [`api/main.py`](../../api/main.py) — search for
  `drop_signal=` in `get_suspicious_activity`.
- **Unit test**: [`api/tests/test_suspicious_ablation.py`](../../api/tests/test_suspicious_ablation.py)
  asserts the score strictly weakens for users who triggered the signal
  and is a no-op for users who did not.
- **Paper artefact**: [`paper/notebooks/ablation_signals.py`](../notebooks/ablation_signals.py)
  calls the endpoint once per signal and writes
  `paper/outputs/table3_ablation.{csv,tex}` — Table 3 in the paper.

## Calibration

Score-to-probability is **not** claimed. The number is an ordinal ranking,
not a calibrated probability. We explicitly do not claim "score 75 = 75%
chance of being a bot" — that would require a held-out calibration set we
don't have.

## Known limits

- Weights are domain-tuned (Hebrew/Arabic political X). Porting to another
  language/domain requires recalibration.
- The labeled sub-sample is small (≤500 users). We report confidence
  intervals via bootstrap in the paper.
- Signals with very low base rate (e.g. `comment_campaigns`) have wide
  precision CIs.
