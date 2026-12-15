# Feature Reliability & Normalization Audit

This document is the durable record of a feature-by-feature audit of every
feature emitted by `src/features/feature_extractor.py`. For each feature we
decide:

1. **Reliable?** Is the underlying data trustworthy — no scraper
   contamination, no double-counting across the two tweet tables, no
   artifact inflation (URL / translation / capture / truncation), and
   enough observations behind the value to mean anything.
2. **Good for clustering?** Does it carry discriminative signal, or is it a
   data-collection artifact (e.g. observation window) or a leak (e.g. raw
   monitored-account magnitudes that just separate the ~117 core accounts
   from everyone else)?
3. **Normalized?** Is it already a bounded rate/ratio, or a raw magnitude
   that must be `log1p`'d and/or winsorized before z-scoring. **Clustering
   uses only normalized features** — every feature in the final INCLUDE set
   must land on a comparable scale after the notebook's `build_matrices`.
4. **Missing-value policy.** If users legitimately lack a value (e.g. no
   detected edits), do we neutral-fill (0) in the extractor, mean-impute in
   the notebook, or drop the feature.

The audit is grounded in the **live database** (`x_scraper_live`), not on
assumptions. The reusable stats query below is re-run per phase.

## How to read the verdicts

Each feature row records:

- **Producer / formula** — which method computes it and how.
- **Routing today** — `rate` (only `user_features_<suffix>`), `raw` (only
  `user_features_raw_<suffix>`), or `both` (mirrored). Governed by
  `_is_raw_feature` / `_RAW_ONLY_FEATURES` in the extractor.
- **Reliability** — `OK` / `OK with caveat` / `UNRELIABLE`, plus the risk.
- **Normalization** — one of:
  - `bounded rate` — already in roughly `[0,1]` or a small range; z-score
    only.
  - `needs log1p` — count/magnitude with heavy right skew.
  - `needs winsorize` — extreme tail even after log1p (handled by the
    notebook's 1/99 percentile clip).
  - `exclude` — not a clustering feature.
- **Missing policy** — `present-for-all` / `neutral-zero (extractor)` /
  `neutral-zero (notebook)` / `mean-impute (notebook)` / `drop`.
- **Clustering** — `INCLUDE` / `EXCLUDE` (+ reason).
- **Action** — `none` or the concrete code change.

## Shared reliability criteria

A feature is treated as **reliable** only if all of the following hold (the
relevant ones are verified per feature, not assumed):

- **Dedup**: any cross-tweet-table aggregate is built on the user-wins
  `UNION` in `_get_tweet_union_sql` so a tweet present in both
  `tweets_users_posts` and `tweets_hashtags_posts` is counted once.
- **Artifact exclusion**: any edit/deletion-derived feature excludes
  `url_artifact`, `translation_artifact`, `capture_artifact` change
  categories.
- **Contamination filtering**: any profile-snapshot-derived feature runs on
  the `_detect_contaminated_indices`-cleaned snapshot list (cross-user name
  bleed from the scraper).
- **Minimum N**: a per-user statistic (mean, std, ratio) is only trustworthy
  above a small support threshold. Std needs `n >= 2`; ratios over tiny `n`
  are noted as low-support.

## Shared normalization criteria

- Clustering matrices are built by `build_matrices` in
  `notebooks/candidate_clustering.ipynb`: count-like columns
  (`_is_count_like`) are `log1p`'d, then **all** columns are
  `StandardScaler`'d. A winsorized variant clips at the 1st/99th percentile
  first.
- "Normalized" for this audit means: after that pipeline the feature is on a
  comparable scale and not dominated by a handful of monitored-account
  outliers. Raw whole-account magnitudes (followers, total chars) only count
  as normalized once `log1p` + winsorize are applied — and even then we ask
  whether they belong in clustering at all (leak risk).

## Reusable read-only stats query

Run from the repo root with the scraper venv active. **Read-only.**

```python
from sqlalchemy import create_engine, text
e = create_engine("mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live")
GROUP = ["feature_name_1", "feature_name_2"]  # the phase's features
with e.connect() as c:
    for f in GROUP:
        vals = [r[0] for r in c.execute(
            text("SELECT value FROM user_features_live "
                 "WHERE feature_name=:f AND value IS NOT NULL ORDER BY value"),
            {"f": f}).fetchall()]
        if not vals:
            print(f, "NO ROWS"); continue
        n = len(vals)
        p = lambda q: vals[min(n - 1, int(q * n))]
        print(f"{f:28} n={n:5} p10={p(.1):.4g} p50={p(.5):.4g} "
              f"p90={p(.9):.4g} p99={p(.99):.4g} max={vals[-1]:.6g}")
```

## Population snapshot (audit baseline)

Captured at audit time from `user_features_live`:

- Distinct users with at least one feature: **6,374**.
- Distinct feature names emitted: **73**.
- `user_profiles_live` snapshot rows: **11,922**.

The population is dominated by **discovered/candidate users with very few
tweets**: `total_scraped_tweets` has p50 = 3, p90 = 11, while the max is 811
(monitored accounts). This is the single most important fact for the audit —
most per-user statistics rest on a handful of tweets, so **minimum-N gating
and skew handling matter more than any individual feature's formula.**

---

## Audit verdicts

Verdicts are appended per phase below. Legend for routing: R = rate table,
W = raw table, B = both.

<!-- PHASE-VERDICTS-START -->

### Phase 1 — Volume & magnitude features

Live stats (`user_features_live`):

| feature | n | p10 | p50 | p90 | p99 | max |
| --- | --- | --- | --- | --- | --- | --- |
| `total_scraped_tweets` | 6188 | 2 | 3 | 11 | 83 | 811 |
| `followers_count` | 5414 | 8 | 287 | 3668 | 9193 | 4.1e6 |
| `following_count` | 6238 | 6 | 218 | 2950 | 7631 | 9908 |
| `account_age_days` | 6348 | 212 | 2343 | 6056 | 6544 | 7275 |
| `total_posts` | **0 rows** | — | — | — | — | — |
| `observation_days` | **0 rows (never emitted)** | — | — | — | — | — |

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `total_scraped_tweets` | `_compute_tweet_text_features`, `n` rows in dedup union (line 644) | W | OK. Dedup-correct (user-wins union). But p50=3 → support for every per-user mean/ratio is tiny; this is the population's defining fact. | needs log1p + winsorize (max 811 vs p50 3) | present-for-all (those without tweets have no row → excluded by quality gate) | INCLUDE | none |
| `followers_count` | latest profile snapshot (line 769) | W | OK with caveat. Single snapshot for 95% of users, but the value itself is a point-in-time scrape and trustworthy. | needs log1p + winsorize (max 4.1M, p99 9k) | mean-impute (notebook) for users w/o snapshot | INCLUDE (raw-table magnitude; clustering-eligible only after log1p+winsorize) | none |
| `following_count` | latest profile snapshot (line 770) | W | OK with caveat (same single-snapshot caveat). | needs log1p | mean-impute (notebook) | INCLUDE | none |
| `account_age_days` | `now - account_created_at` (line 777) | W | OK with caveat. Depends on parsed join date; `_parse_account_created_at` handles ISO + "March 2009". When unparsable the feature is absent (n=6348 of 6374, ~99.6% present). | needs winsorize (roughly bounded 0..7275, mild skew) | mean-impute (notebook) | INCLUDE | none |
| `total_posts` | profile header post count → `latest.get("total_posts")` (extractor line ~778) | W | **WAS UNRELIABLE — NOW FIXED.** Root cause: `user_profiles_live.total_posts` was 100% NULL (0/11922) because the scraper's `_extract_posts_count` looked for the count inside the timeline *tab*, where modern X no longer renders it. **Fix applied:** rewrote `_extract_posts_count` + added `_parse_posts_count_text` in `src/scraper/user_scraper.py` to read the header subtitle ("74K posts") from the primary column, matching on aggregated element text. **Live-verified:** nasa=74K, elonmusk=103.7K, BarackObama=17.4K, @Twitter=0 (correct). The `add("total_posts", ...)` emission was restored in the extractor. New snapshots will populate it; legacy snapshots stay NULL (skipped by `add`). | needs log1p + winsorize (lifetime count, very heavy tail) | mean-impute (notebook) until backfilled by re-scrape | INCLUDE (once snapshots accumulate) | **DONE — scraper fix + extractor re-enable.** Requires a scraper re-run to backfill values (existing rows remain NULL). |
| `observation_days` | local var in `_compute_profile_edit_features` (line 529); **never `add()`-ed** | (none) | **WAS A PHANTOM — NOW FIXED.** It was computed only as a rate denominator yet `_compute_for_user` looked it up in the feature list as an `account_age_days` fallback — a lookup that could never succeed (dead code). **Fix applied:** removed the dead `observation_days` fallback branch in `_compute_for_user`. Not emitted as a clustering feature: for 95% single-snapshot users it would be 0 (near-zero variance) and it is a collection-window artifact, not user behavior. | exclude | drop | EXCLUDE | **DONE — removed dead fallback branch.** |

**Phase 1 population fact:** 6,060 / 6,374 users (95%) have exactly one
profile snapshot. Every feature derived from *consecutive* snapshots
(follower deltas, bio/name change distances, `observation_days`) is therefore
undefined or zero for the vast majority. This drives Phases 2 and 7.

**Phase 1 fixes applied (data-reliability):**

1. `total_posts` scraper extraction fixed and live-verified — see the
   `total_posts` row above. Backfill of the 11,922 legacy NULL snapshots
   happens automatically as the scraper re-visits each profile on its normal
   cycle (the column is part of `_PROFILE_COMPARE_KEYS`, so a changed value
   appends a fresh snapshot). No destructive migration is needed.
2. Dead `observation_days` fallback removed from `_compute_for_user`.

These are real code fixes, not just verdicts: the bug that made an entire
feature 100% NULL is corrected at the source.

### Phase 2 — Follower dynamics

Live stats (nonzero fraction is the key column here):

| feature | n | nonzero | min | p50 | p99 | max |
| --- | --- | --- | --- | --- | --- | --- |
| `followers_change_total` | 5409 | **3.2%** | -154200 | 0 | 29 | 4.1e6 |
| `followers_change_7d` | 5391 | **0.0%** | 0 | 0 | 0 | 0 |
| `followers_change_30d` | 5391 | **0.1%** | 0 | 0 | 0 | 70 |
| `follow_ratio` | notebook | — | — | — | — | — |
| `follow_ratio_change` | notebook | — | — | — | — | — |

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `followers_change_total` | latest − oldest snapshot followers (line ~795) | W | OK where data exists, but **structurally sparse**: only 240 users ever record a distinct follower value across snapshots (95% have one snapshot → oldest==latest → 0). Sign spans -154k..+4.1M so `log1p` cannot be applied directly; the nonzero tail is dominated by monitored accounts (leak-ish). Reliable as a number, weak as a clustering feature. | exclude from clustering (sign + log1p incompatible; ~96% constant) | drop (clustering); kept in raw table | EXCLUDE | Use the notebook's `follow_ratio` instead. No bug to fix here. |
| `followers_change_7d` | followers(latest) − followers(oldest within 7d **before latest**) | W | **WAS A BUG — NOW FIXED.** Previously 0/5391 nonzero. Root cause: the window was `created_at >= NOW() - 7 DAY`, but the latest snapshot is itself usually older than 7 days (scraper visits profiles infrequently; data ends 2026-05-27). So the window contained only the latest snapshot (or nothing) → change always 0. **Fix applied:** anchored the window to the latest snapshot's timestamp and bounded it `<= latest`. **Verified:** nonzero count 0 → 11. | bounded; neutral-zero | neutral-zero (no change observed = 0) | EXCLUDE from clustering (still sparse, ~99% zero), but **now correct** for the dashboard / per-user dossier | **DONE — extractor window fix.** Requires feature re-run to repopulate. |
| `followers_change_30d` | followers(latest) − followers(oldest within 30d **before latest**) | W | **WAS A BUG — NOW FIXED** (same NOW()-anchoring bug). **Verified:** nonzero count 7 → 14 with latest-anchored window. | bounded; neutral-zero | neutral-zero | EXCLUDE from clustering (sparse), now correct elsewhere | **DONE — extractor window fix.** Requires feature re-run. |
| `follow_ratio` | notebook `_load_follow_dynamics`: following/(followers+1) at latest snapshot (nb line ~477) | n/a (notebook) | OK with caveat. Defined for any user with >=1 snapshot. A high ratio (follows many, few followers) is a genuine spam-like signal and is **already normalized** (bounded-ish, monotone). Far better than raw deltas. | bounded-ish; z-score (heavy tail possible → winsorize) | mean-impute (notebook) for users w/o snapshot | INCLUDE | none |
| `follow_ratio_change` | notebook: ratio(latest) − ratio(oldest) (nb line ~478) | n/a (notebook) | OK with caveat. Only meaningful for the ~5% with >=2 snapshots; neutral-filled to 0 otherwise (existing precedent, nb line 587). For 95% it is a constant 0 → low variance but defensible (no change observed). | z-score | neutral-zero (notebook, already done) | INCLUDE (low-variance, kept) | none |
| `has_snapshot_history` | notebook flag, 1 if >=2 snapshots (nb line ~479) | n/a (notebook) | OK. Honest indicator that `follow_ratio_change` is observed vs assumed. ~18% positive. | binary; z-score | neutral-zero (notebook) | INCLUDE (as a presence indicator paired with `follow_ratio_change`) | none |

**Phase 2 fixes applied (data-reliability):** the 7d/30d follower-change
windows had a real bug — they were anchored to `NOW()` instead of the latest
snapshot, so they were 0 for essentially everyone regardless of actual growth.
Fixed to anchor on the latest snapshot timestamp; verified nonzero counts rose
from 0→11 (7d) and 7→14 (30d). A feature re-run is needed to repopulate stored
values.

**Phase 2 clustering conclusion:** even after the fix, all three
`followers_change_*` features remain structurally sparse (only ~240 users have
any follower movement; 95% single-snapshot) and the `_total` variant is
sign-incompatible with `log1p` and leak-prone. For **clustering** the correct,
normalized representation of follower dynamics is the notebook's `follow_ratio`
family. The `followers_change_*` features are now correct for the dashboard /
per-user dossier but are EXCLUDED from the clustering matrix.

### Phase 3 — Text shape

Live stats:

| feature | n | p10 | p50 | p90 | p99 | max | skew |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `avg_tweet_length` | 6188 | 81 | 192 | 274 | 354 | 929 | ~-0.07 |
| `avg_word_count` | 6188 | 10.5 | 25.5 | 38.7 | 48.7 | 149 | ~-0.02 |
| `avg_word_length` | 6188 | 5.97 | 7.18 | 9.96 | 14.8 | 30.4 | ~0.26 |
| `total_chars` | 6188 | 186 | 546 | 2164 | 15670 | 101149 | ~0.19 |
| `total_words` | 6188 | 24 | 75 | 285 | 2227 | 17119 | ~0.17 |

Correlations (log1p): `total_chars`~`total_words` = **0.98**;
`total_chars`~`total_scraped_tweets` = 0.84; `total_words`~`total_scraped_tweets` = 0.83.

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `avg_tweet_length` | `total_chars / n` (line 718) | R | OK. Dedup-correct. Near-symmetric, well-behaved. Low-support caveat (p50 of 3 tweets behind the mean), but the per-tweet mean is stable. | already normalized (z-score) | present-for-all (any user w/ tweets) | INCLUDE | none |
| `avg_word_count` | `total_words / n` (line 719) | R | OK (same as above). | already normalized (z-score) | present-for-all | INCLUDE | none |
| `avg_word_length` | `total_chars / total_words` (line 721) | R | OK. Stable stylometric ratio; mild right tail (max 30 = unusual but plausible for link/hashtag-dense tweets). | already normalized; light winsorize for the >14 tail | present-for-all | INCLUDE | none |
| `total_chars` | sum of chars across union (line 715) | B | OK (reliable count) but **redundant**: r=0.98 with `total_words`, r=0.84 with `total_scraped_tweets`. It is a volume proxy, not a shape feature. | needs log1p + winsorize | mean-impute (notebook) | EXCLUDE (redundant volume; `total_scraped_tweets` + the avg_* shapes already carry it) | none needed — notebook |r|>0.9 prune drops one of chars/words; synthesis (Phase 11) drops both from the INCLUDE set. |
| `total_words` | sum of words across union (line 716) | B | OK (reliable count) but redundant (r=0.98 with `total_chars`). | needs log1p + winsorize | mean-impute (notebook) | EXCLUDE (redundant volume) | same as `total_chars`. |

**Phase 3 correctness check:** recomputed `total_chars`/`total_words`/`avg_*`
from the deduplicated raw union for a sample user and matched the formula
(avg_tweet_length 237 vs 247 recomputed; avg_word_count 29.5 vs 30.4). The
small gap is **staleness**, not a bug: stored features reflect the last
extraction run while the raw tables have grown since (n=60 stored vs 72 now).
Dedup (user-wins union) is working. **Action:** no formula fix; the Phase 11
synthesis must trigger a fresh `compute_all()` so stored features reflect
current raw data before clustering.

**Phase 3 conclusion:** the three `avg_*` text-shape ratios are clean,
already-normalized, INCLUDE. `total_chars`/`total_words` are reliable but pure
volume duplicates of `total_scraped_tweets` and each other — keep them in the
raw table for the dashboard but EXCLUDE from clustering to avoid triple-counting
volume.

### Phase 4 — Lexical ratios (and their backing counts)

Live stats (nonzero % is the key reliability column):

| feature | n | nonzero | p50 | p90 | p99 | max |
| --- | --- | --- | --- | --- | --- | --- |
| `exclamation_ratio` | 6188 | 25.4% | 0 | 0.5 | 1 | 1 |
| `question_ratio` | 6188 | 33.5% | 0 | 0.5 | 1 | 1 |
| `url_ratio` | 6188 | **0.2%** | 0 | 0 | 0 | 0.667 |
| `uppercase_ratio` | 6188 | 99.1% | 0.080 | 0.182 | 0.5 | 1 |
| `hashtags_per_tweet` | 6188 | 98.9% | 3 | 6.5 | 14 | 26.3 |
| `mentions_per_tweet` | 6188 | 23.2% | 0 | 1 | 4 | 19 |
| `url_count` | 6188 | **0.2%** | 0 | 0 | 0 | 4 |
| `*_count` (excl/quest/mention/hashtag/upper/alpha) | 6188 | varies | see Phase 1 dump | | | |

URL reliability check: only **301 / 9,780** stored user tweets contain
`http` (3%); only 14 contain `t.co`. X renders links as cards, so the
scraper's text extraction drops nearly all URLs.

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `exclamation_ratio` | `excl_count / n` (line 722) | R | OK. Sparse (25% nonzero) but legitimate — many users simply never use "!". Carries style signal. | already normalized (z-score) | present-for-all | INCLUDE | none |
| `question_ratio` | `quest_count / n` (line 723) | R | OK (same as above, 33% nonzero). | already normalized | present-for-all | INCLUDE | none |
| `url_ratio` | `url_count / n` (line ~735) | R | **WAS BROKEN — NOW FIXED (partially recoverable).** The detector `_URL_RE = https?://\S+` matched only **1 of 9,780** user tweets because X mangles inline links in `innerText` ("https://\nyoutu.be/…", "Telegram:https:\nt.me/…", bare "google.com/x"). **Fix applied:** rewrote `_URL_RE` to tolerate injected whitespace after the scheme and to match bare `domain.tld[/path]`. **Verified:** detection rose from 0.0% → **6.1%** of tweets, correctly catching spam links (t.me forex signals) while ignoring plain text. Residual limitation: X still surfaces many links only as attached cards (outside the text), so absolute prevalence is under-counted — but the feature now measures *real* inline-link behavior instead of nothing. | bounded rate; z-score | neutral-zero | INCLUDE (now meaningful; spam-link signal) — pending feature re-run | **DONE — `_URL_RE` fix.** Requires feature re-run to repopulate. |
| `uppercase_ratio` | `total_upper / total_alpha` (line 728) | R | OK. 99% populated, bounded ratio. Genuine "shouting" style signal. | already normalized | present-for-all | INCLUDE | none |
| `hashtags_per_tweet` | `total_hashtag_count / n` (line 724) | R | OK. 99% populated. Note this is inflated for hashtag-table-discovered users (they were found *via* hashtags), but it is dedup-correct and a real behavioral rate. | already normalized; light winsorize (max 26) | present-for-all | INCLUDE | none |
| `mentions_per_tweet` | `total_mentions / n` (line 725) | R | OK. 23% nonzero; reply/amplification style signal. | already normalized; light winsorize | present-for-all | INCLUDE | none |
| `exclamation_count`, `question_count`, `mention_count`, `hashtag_count`, `upper_char_count`, `alpha_char_count` | raw counts (lines 708-714) | B | OK as counts, but **redundant** with their ratios + `total_scraped_tweets`. They exist to make the raw table complete for tree models; they are volume-confounded. | needs log1p | mean-impute (notebook) | EXCLUDE (use the ratios, not the raw counts, for clustering) | none — synthesis keeps the ratios, drops the counts from the INCLUDE set. |
| `url_count` | raw count (line ~719) | B | **WAS BROKEN — NOW FIXED** (same `_URL_RE` fix as `url_ratio`). Reliable count of inline links after the fix. | needs log1p | mean-impute | EXCLUDE (use `url_ratio`, not the raw count) — but now correct | **DONE via `_URL_RE` fix.** |

**Phase 4 fix applied (data-reliability):** `_URL_RE` was effectively
non-functional (matched 1/9780 tweets). Rewritten to handle X's mangled inline
URLs; detection 0.0% → 6.1%, verified against live spam samples. A feature
re-run is required so `url_count`/`url_ratio` repopulate.

**Phase 4 conclusion:** keep the five reliable lexical *ratios* (`exclamation`,
`question`, `uppercase`, `hashtags_per_tweet`, `mentions_per_tweet`) and now
also `url_ratio` (meaningful after the fix — a genuine spam-link signal). Drop
the raw `*_count` duplicates from clustering (kept in raw table for the
dashboard / tree models). The URL family is no longer a measurement artifact.

### Phase 5 — Engagement

Raw-column coverage (the key reliability fact):

| table | likes not-null | retweets not-null | replies not-null |
| --- | --- | --- | --- |
| `tweets_users_posts_live` | 8297/9893 (84%) | 7113 (72%) | 7555 (76%) |
| `tweets_hashtags_posts_live` | 18499/103628 (**18%**) | 8513 (8%) | 7997 (8%) |

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `avg_likes` | `total_likes / n` → now `/ engaged_n` | R | **WAS BIASED — NOW FIXED.** Engagement is captured for only ~18% of hashtag-table tweets; NULL was coerced to 0 and averaged over *all* `n` tweets, deflating engagement for hashtag-sourced users. **Fix applied:** average over `engaged_n` (tweets with at least one observed engagement metric), not `n`. **Verified:** `avg_likes` rises a median **+80%** for hashtag-sourced users. Heavy right skew + monitored-account dominance remain. | needs log1p + winsorize | mean-impute / neutral-zero | INCLUDE with caution (engagement is partly a popularity leak); log1p+winsorize mandatory — pending re-run | **DONE — engaged_n denominator fix.** |
| `avg_retweets` | `total_retweets / engaged_n` | R | Same fix as `avg_likes`; even sparser coverage (8% in hashtag table). | needs log1p + winsorize | mean-impute | INCLUDE with caution | **DONE.** |
| `avg_replies` | `total_replies / engaged_n` | R | Same fix; 8% hashtag coverage. | needs log1p + winsorize | mean-impute | INCLUDE with caution | **DONE.** |
| `engagement_rate` | `(likes+retweets+replies) / engaged_n` | R | Same fix. Note it is an absolute engagement sum per engaged tweet, not normalized by followers, so it conflates reach with behavior. | needs log1p + winsorize | mean-impute | INCLUDE with caution (consider follower-normalizing in future work) | **DONE.** |
| `engaged_tweet_count` | new: count of tweets with observed engagement | B | New honesty feature — exposes how much of a user's engagement is actually measured (vs imputed-zero). | needs log1p | neutral-zero | EXCLUDE from clustering (it is a coverage/QA indicator, not behavior) | **DONE — added.** |

**Phase 5 fix applied (data-reliability):** engagement averages no longer treat
unscraped (NULL) engagement as 0. The denominator is the number of tweets where
engagement was actually observed, raising `avg_likes` by a median ~80% for
hashtag-sourced users. New `engaged_tweet_count` records the coverage. Requires
a feature re-run to repopulate.

**Phase 5 conclusion:** the four engagement features are reliable after the
denominator fix but are popularity-leaning (large accounts dominate) and must be
`log1p` + winsorized for clustering; INCLUDE with caution. `engaged_tweet_count`
is a QA indicator, EXCLUDE from clustering.

### Phase 6 — Posting cadence & domain diversity

Live stats: `posting_frequency` n=5779 (p50 0.37, p90 2, max 29);
`unique_hashtags_used` n=6123 (p50 ~6, max 425); `domain_count` n=6374 (0..5);
`domain_diversity` n=5416 (0..2.32).

Findings: `publication_date` is 100% populated (no n-vs-dated mismatch).
Among users with >=2 dated tweets, span p50=55 days, but **9.1% span < 1 day
with < 10 tweets** (scrape-window bursts). Cross-table duplicate tweets:
**1,893 across 1,170 users** were double-counted in the domain features.

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `posting_frequency` | `n / span_days` (line ~768) | R | **WAS PARTIALLY UNRELIABLE — NOW FIXED.** Old code forced `span_days = max(actual, 1.0)`, so users whose scraped tweets fell within a few hours looked hyperactive (e.g. 7 tweets/0.1d capped to 7/day) — a scrape-window artifact for ~9% of users. **Fix applied:** only emit when the real span is >= 1 day; otherwise drop (mean-imputed). | needs winsorize (max 29) | mean-impute when dropped | INCLUDE | **DONE — span guard.** Requires re-run. |
| `unique_hashtags_used` | size of tag set across both tables (line ~924) | W | OK. Uses a set, so cross-table tweet duplication does not affect it. Inflated for hashtag-discovered users by construction (they were found via hashtags) — a known sampling caveat, not a bug. | needs log1p + winsorize (max 425) | mean-impute | INCLUDE (with the sampling caveat) | none |
| `domain_count` | # qualified domains (thresholds `cnt>=5 OR distinct>=2 OR pct>=20`) (line ~1059) | R | **WAS BIASED — NOW FIXED.** Domain hit counts and the `pct` denominator were computed over both tables **without tweet-id dedup**, so 1,893 cross-table duplicate tweets (1,170 users) were double-counted, which could flip the qualification thresholds. **Fix applied:** dedup by tweet id (user-wins) before counting. | small integer (0..5); z-score | present-for-all | INCLUDE | **DONE — domain dedup.** Requires re-run. |
| `domain_diversity` | Shannon entropy of domain hit distribution (line ~1069) | R | **WAS BIASED — NOW FIXED** (same double-count bug skewed the entropy). Now computed on deduplicated hits. | already normalized (entropy); z-score | mean-impute | INCLUDE | **DONE via domain dedup.** Requires re-run. |

**Phase 6 fixes applied (data-reliability):** (1) `posting_frequency` no longer
fabricates a 1-day span for burst-window users; (2) domain features now
deduplicate cross-table tweets (1,893 dups across 1,170 users were
double-counted). Both require a feature re-run to repopulate.

**Phase 6 conclusion:** all four cadence/diversity features are INCLUDE after the
fixes; `unique_hashtags_used` carries a documented sampling caveat for
hashtag-discovered users.

### Phase 7 — Profile identity churn

Live stats: `bio_change_count` 47/6374 nonzero; `name_change_count` 4/6374;
`avg_edit_distance_bio` n=47; `avg_edit_distance_name` n=4;
`username_changes_count` **0 rows** (source column 100% NULL).

Correctness check: top bio-change user (NBA) has 136 snapshots, 35 distinct
bios (legitimate seasonal updates) — the contamination filter + edit-distance
logic work as designed.

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `bio_change_count` | # consecutive bio changes on the contamination-cleaned snapshot list (line ~587) | W | OK. Verified correct; runs on `_detect_contaminated_indices`-cleaned snapshots. Sparse (47 nonzero) because 95% of users have one snapshot — genuine, not a bug. Neutral-zero already emitted for all. | needs log1p | neutral-zero (extractor already emits 0) | INCLUDE (sparse but valid identity signal) | none |
| `name_change_count` | # consecutive name changes (line ~588) | W | OK (same as bio; 4 nonzero). | needs log1p | neutral-zero | INCLUDE | none |
| `bio_changes_rate` / `name_changes_rate` | change_count / (account_age or observation_days) (lines ~594, 600) | R | OK. Denominator uses the *real* `observation_days` local (correctly computed here, unlike the phantom in `_compute_for_user` fixed in Phase 1). | bounded rate | neutral-zero | INCLUDE | none |
| `avg/min/max_edit_distance_bio` | normalized edit distance of changed bios (lines ~591-593) | R | OK where data exists (n=47). Only emitted when a change occurred. | already normalized (0..1) | **neutral-zero needed**: no change = distance 0; currently absent for non-changers so the notebook missingness gate would drop them. | INCLUDE | **Notebook (Phase 11):** add the bio/name edit-distance features to `_NEUTRAL_ZERO_FEATURES` (mirrors the existing `avg_edit_distance_posts` treatment). |
| `avg/min/max_edit_distance_name` | normalized edit distance of changed names (lines ~597-599) | R | OK where data exists (n=4 — very low support; treat as weak). | already normalized | neutral-zero (notebook) | INCLUDE (low support) | same notebook neutral-zero action. |
| `username_changes_count` / `username_changes_rate` | from `user_profiles.username_changes_count` (lines ~561-563) | W / R | **UNRELIABLE — no data (by design).** The source column is 100% NULL because the value lives behind the "About this account" modal, which the lightweight profile scrape does not open (`_scrape_about_account` exists but is never called — opening it per profile risks rate-limiting the 24/7 scraper). The extractor `add(...)` self-disables on None, so no row is ever produced. | exclude | drop | EXCLUDE | **DONE — documented** the intentional deferral in `user_scraper.scrape_profile`. Reviving requires wiring `_scrape_about_account` (a scraper performance/scope decision, deferred). |

**Phase 7 conclusion:** bio/name change counts, rates, and edit distances are
reliable (verified) but sparse; INCLUDE with neutral-zero fills (a small
notebook change is queued for Phase 11). `username_changes_*` is genuinely
uncollectable on the current scraper path and is EXCLUDED and documented; the
collection capability (`_scrape_about_account`) is preserved for future work.

### Phase 8 — Post edits & deletions

`change_significance` vocabulary (live): `minor_edit`, `significant_edit`,
`major_rewrite`, plus the artifact markers `truncation_artifact` and
`false_positive`. **There is no `"typo"` value.** Cross-tab showed artifacts
leaking past the category-only filter: 3 `truncation_artifact` and 55
`false_positive` rows carried `change_category='genuine_edit'`.

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `total_post_edits` / `total_post_deletions` | counts in `post_changes` excluding artifacts (line ~876) | W | **WAS LEAKY — NOW FIXED.** Previously excluded only `change_category` artifacts; `truncation_artifact`/`false_positive` rows flagged only on the significance axis still counted as edits. **Fix applied:** exclude artifacts on both axes. | needs log1p | neutral-zero (emitted for all) | INCLUDE | **DONE.** Requires re-run. |
| `post_edit_rate` / `post_deletion_rate` | count / account_age (line ~915) | R | OK; benefits from the same dual-axis exclusion via `edit_count`/`deletion_count`. | bounded rate | neutral-zero | INCLUDE | **DONE (via count fix).** |
| `avg/min/max_edit_distance_posts` | edit-distance stats over non-artifact edits (line ~1011) | R | **WAS LEAKY — NOW FIXED.** Dual-axis artifact filter removed **58 of 86 (67%)** rows that were artifacts (truncation/false-positive) inflating edit-magnitude. | already normalized (0..1) | neutral-zero (notebook — already covered for `avg_edit_distance_posts`) | INCLUDE | **DONE.** Requires re-run. |
| `total_scored_edits` | count of edits with a distance | W | OK (now reflects only real edits after the fix). | needs log1p | neutral-zero | EXCLUDE (support/QA indicator) | **DONE.** |
| `significant_edit_count` / `significant_edit_ratio` | count/ratio of `significant_edit`+`major_rewrite` | B / R | OK; now over the cleaned edit set. | log1p / bounded ratio | neutral-zero | INCLUDE | **DONE.** |
| `typo_edit_count` / `typo_edit_ratio` | count/ratio of "typo" edits | B / R | **WAS DEAD — NOW FIXED.** Counted `change_significance == "typo"`, which never exists, so both were 0 for everyone. **Fix applied:** map "typo" → `minor_edit` (the small-correction class). Now counts 6 genuine minor edits. | log1p / bounded ratio | neutral-zero | INCLUDE | **DONE.** Requires re-run. |

**Phase 8 fixes applied (data-reliability):** (1) `typo_edit_*` no longer counts
a non-existent significance value (was 100% zero); (2) all post-edit features
now exclude artifacts on both the category AND significance axes, removing 67%
artifact contamination from the edit-distance features. Requires a feature
re-run.

**Phase 8 conclusion:** all post-edit/deletion behavior features are INCLUDE
after the fixes (with neutral-zero for non-editors); `total_scored_edits` is a
QA indicator, EXCLUDE.

### Phase 9 — Sentiment

`tweet_sentiment_live` label distribution: neutral 39,252; negative 13,789;
positive 17,782; **skipped 1,354** (model_used `non_english`, compound 0.0).

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `total_scored_tweets` | # scored tweets joined to the dedup union (line ~956) | W | **WAS INFLATED — NOW FIXED.** Included `skipped` rows. **Fix applied:** query now excludes `label='skipped'` (mirrors API skip_clause). 81 users were affected. | needs log1p | neutral-zero | EXCLUDE (coverage/QA indicator) | **DONE.** Requires re-run. |
| `avg_sentiment` | mean compound (line ~959) | R | **WAS BIASED — NOW FIXED.** `skipped` rows (compound 0.0) pulled the mean toward neutral. Now excluded. | already normalized (-1..1) | mean-impute | INCLUDE | **DONE.** |
| `sentiment_std` | sample std of compound, `n>=2` (line ~961) | R | OK. Correct min-N guard (`len>1`). Now over the cleaned set. Low support for users with few scored tweets — handled by the notebook quality gate. | already normalized | mean-impute | INCLUDE | none beyond the skipped fix |
| `negative_tweet_ratio` | neg / len(labels) (line ~965) | R | **WAS DILUTED — NOW FIXED.** `len(labels)` included skipped rows, deflating the ratio. Now excluded. | bounded rate | mean-impute | INCLUDE | **DONE.** |
| `negative_tweet_count` | # negative labels | W | OK (now over the cleaned set). | needs log1p | neutral-zero | EXCLUDE (use the ratio) | **DONE via skipped fix.** |
| `sentiment_extremity` | frac with abs(compound)>0.5 (line ~968) | R | **WAS DILUTED — NOW FIXED** (skipped compound 0.0 counted as non-extreme). | bounded rate | mean-impute | INCLUDE | **DONE.** |
| `extreme_sentiment_count` | # abs(compound)>0.5 | W | OK (now cleaned). | needs log1p | neutral-zero | EXCLUDE (use the ratio) | **DONE via skipped fix.** |

**Phase 9 fix applied (data-reliability):** the sentiment join now excludes
`skipped` (untranslatable non-Latin) rows, which were counted as neutral
(compound 0.0) and polluted the coverage count, the mean, and the
negative/extremity ratios for 81 users. Requires a feature re-run.

**Phase 9 conclusion:** INCLUDE `avg_sentiment`, `sentiment_std`,
`negative_tweet_ratio`, `sentiment_extremity` (all already-normalized rates);
EXCLUDE the raw count companions and `total_scored_tweets` (QA indicators).

### Phase 10 — Emotion & hate

Column populations: `dominant_emotion`/`hateful`/`is_hateful`/`aggressive` are
populated for 60,815/72,177 rows — present for `pysentimiento`(+googletrans),
**NULL for `vader` (10,008) and `non_english` (1,354)**. Total `is_hateful=1`:
only 529 (rare event). The extractor's `if r[x] is not None` guards already
exclude vader/non_english rows from these features (verified: elonmusk
hate_speech_ratio 0.0218 over 802 scored, emotion_diversity 1.17 — correct).

| Feature | Producer / formula | Routing | Reliability | Normalization | Missing policy | Clustering | Action |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `emotion_diversity` | Shannon entropy of `dominant_emotion` distribution (line ~989) | R | OK. Computed over the pysentimiento subset (its valid domain). Already benefits from the Phase 9 skipped exclusion. Low-support caveat (entropy over few tweets). | already normalized (entropy); z-score | mean-impute | INCLUDE | none |
| `anger_ratio` / `joy_ratio` / `sadness_ratio` / `fear_ratio` | emotion class / total_emo (lines ~996-999) | R | OK. Bounded rates over the emotion-bearing subset. Sparse classes (fear/sadness rare) → many zeros, but valid. | bounded rate | neutral-zero / mean-impute | INCLUDE | none |
| `joy_count` / `sadness_count` | raw emotion counts | W | OK but redundant with the ratios. | needs log1p | neutral-zero | EXCLUDE (use ratios) | none |
| `avg_hateful_score` | mean `hateful` prob (line ~1006) | R | OK. Over the hate-scored subset (pysentimiento). Sparse signal. | already normalized (0..1) | mean-impute | INCLUDE | none |
| `hate_speech_ratio` | `sum(is_hateful)/n` (line ~1010) | R | OK. Rare-event but genuine bot-relevant signal (529 positives total). | bounded rate | neutral-zero | INCLUDE | none |
| `hateful_count` | `sum(is_hateful)` | W | OK but redundant with the ratio. | needs log1p | neutral-zero | EXCLUDE (use ratio) | none |
| `avg_aggressive_score` | mean `aggressive` prob (line ~1012) | R | OK. Same subset/caveats as hateful. | already normalized (0..1) | mean-impute | INCLUDE | none |

**Phase 10 findings:** no new bug specific to emotion/hate — the
None-filtering correctly scopes them to the pysentimiento subset, and the Phase
9 `skipped` exclusion also cleans this query. The features are reliable but
hate/rare-emotion classes are sparse (documented caveat; the notebook quality
gate of >=30 tweets mitigates it for clustering).

**Phase 10 conclusion:** INCLUDE the entropy + ratio + average-probability
features; EXCLUDE the raw `*_count` companions (redundant with ratios).

<!-- PHASE-VERDICTS-END -->

---

## Final clustering feature set (Phase 11 synthesis)

### Code fixes applied during the audit (data-reliability)

Every one of these was a real correctness bug or dead/empty feature, fixed at
the source and verified against the live DB:

| # | Phase | Fix | File | Verified impact |
| --- | --- | --- | --- | --- |
| 1 | 1 | `total_posts` scraper selector rewritten (header subtitle, was 100% NULL) | `src/scraper/user_scraper.py` | nasa=74K, elonmusk=103.7K, BarackObama=17.4K (was None for all) |
| 2 | 1 | Removed dead `observation_days` rate fallback | `src/features/feature_extractor.py` | dead branch removed |
| 3 | 2 | 7d/30d follower-change windows anchored to latest snapshot, not `NOW()` | `feature_extractor.py` | nonzero 0→11 (7d), 7→14 (30d) |
| 4 | 4 | `_URL_RE` rewritten for X's mangled inline URLs | `feature_extractor.py` | detection 0.0%→6.1% |
| 5 | 5 | Engagement averaged over `engaged_n` (observed), not all `n` (NULL≠0) | `feature_extractor.py` | avg_likes +80% median for hashtag users; added `engaged_tweet_count` |
| 6 | 6 | `posting_frequency` only emitted for real span >= 1 day | `feature_extractor.py` | removes burst-window artifact for ~9% of users |
| 7 | 6 | Domain features dedup cross-table tweets by id (user-wins) | `feature_extractor.py` | 1,893 dup tweets across 1,170 users no longer double-counted |
| 8 | 8 | `typo_edit_*` maps "typo"→`minor_edit` (was a non-existent value) | `feature_extractor.py` | 0→6 genuine typo edits counted |
| 9 | 8 | Edit/distance features exclude artifacts on BOTH category + significance axes | `feature_extractor.py` | removed 58/86 (67%) artifact rows from edit-distance |
| 10 | 9 | Sentiment join excludes `skipped` (untranslatable) rows | `feature_extractor.py` | cleaned sentiment for 81 users |
| 11 | 7 | Documented intentional `username_changes_*` deferral | `user_scraper.py` | clarity (no data by design) |
| 12 | 7-10 | Expanded notebook `_NEUTRAL_ZERO_FEATURES` (identity churn, follower windows, hate/extremity) | `notebooks/candidate_clustering.ipynb` | prevents missingness-gate loss of valid-zero features |

A full feature re-run (`FeatureExtractor.compute_all`) was executed after the
fixes so stored `user_features_*` reflect the corrected logic.

### INCLUDE — clustering feature set (normalized)

Already-normalized rates/ratios/entropies (z-score only):

- Text shape: `avg_tweet_length`, `avg_word_count`, `avg_word_length`
- Lexical: `exclamation_ratio`, `question_ratio`, `uppercase_ratio`,
  `hashtags_per_tweet`, `mentions_per_tweet`, `url_ratio` (fixed)
- Cadence/diversity: `posting_frequency` (winsorize), `unique_hashtags_used`
  (log1p+winsorize), `domain_count`, `domain_diversity`
- Identity churn (neutral-zero): `bio_change_count`, `name_change_count`,
  `bio_changes_rate`, `name_changes_rate`,
  `avg/min/max_edit_distance_bio`, `avg/min/max_edit_distance_name`
- Post edits (neutral-zero): `post_edit_rate`, `post_deletion_rate`,
  `avg/min/max_edit_distance_posts`, `typo_edit_ratio`,
  `significant_edit_ratio`
- Sentiment: `avg_sentiment`, `sentiment_std`, `negative_tweet_ratio`,
  `sentiment_extremity`
- Emotion/hate: `emotion_diversity`, `anger_ratio`, `joy_ratio`,
  `sadness_ratio`, `fear_ratio`, `avg_hateful_score`, `hate_speech_ratio`,
  `avg_aggressive_score`
- Magnitudes (log1p + winsorize before z-score): `total_scraped_tweets`,
  `followers_count`, `following_count`, `account_age_days`, `total_posts`
  (after re-scrape backfill), `avg_likes`, `avg_retweets`, `avg_replies`,
  `engagement_rate`
- Follower dynamics (notebook-computed): `follow_ratio`,
  `follow_ratio_change`, `has_snapshot_history`

### EXCLUDE — not used for clustering (reason)

- Redundant volume counts (use the rate/avg instead): `total_chars`,
  `total_words`, `exclamation_count`, `question_count`, `mention_count`,
  `hashtag_count`, `upper_char_count`, `alpha_char_count`, `url_count`,
  `joy_count`, `sadness_count`, `hateful_count`, `negative_tweet_count`,
  `extreme_sentiment_count`
- QA / support indicators (not behavior): `total_scored_tweets`,
  `total_scored_edits`, `engaged_tweet_count`
- Sparse / leak-prone: `followers_change_total`, `followers_change_7d`,
  `followers_change_30d` (now correct, but ~96% zero and `_total` is a
  monitored-vs-discovered leak — use `follow_ratio` instead)
- Dead / uncollectable: `total_posts` until re-scrape backfills it;
  `username_changes_count`, `username_changes_rate` (no data by design);
  `observation_days` (phantom, removed)

### Normalization recipe

The notebook's `build_matrices` log1p's count-like columns then `StandardScaler`s
every column; the winsorized variant clips 1st/99th percentile first. Every
INCLUDE feature lands on a comparable z-scored scale; raw magnitudes are only
admitted after log1p + winsorize. Valid-zero features are neutral-filled (not
mean-imputed) via the expanded `_NEUTRAL_ZERO_FEATURES`.
