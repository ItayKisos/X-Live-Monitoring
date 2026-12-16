"""Centralised API-side constants.

Pulled out of api/main.py so the values are greppable and documented in
one place. When the paper cites a threshold, it links here.
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# Bot-signal weights
# ---------------------------------------------------------------------------
# Additive weights for the 18 suspicion signals. Rationale for each weight
# lives in paper/methodology/signal-weights.md — changing any value here
# requires updating that doc AND rerunning the ablation table.

SIGNAL_WEIGHTS: dict[str, int] = {
    # Tier A — very high precision
    "comment_campaigns": 20,
    # Tier B — high precision
    "posting_bursts": 15,
    "new_account_high_activity": 15,
    "high_hate_aggression": 15,
    "engagement_anomaly": 15,
    "content_repetition": 15,
    "temporal_coordination": 15,
    "amplification_ring": 15,
    # Tier C — suggestive
    "low_sentiment_variance": 8,
    "emotion_monotony": 8,
    "regular_posting_times": 8,
    "chameleon_users": 8,
    "hashtag_stuffing": 8,
    "url_spam_ratio": 8,
    # Tier D — weak individually, meaningful when stacked
    "suspicious_follower_ratio": 4,
    "high_edit_delete_rate": 4,
    "frequent_username_changes": 4,
    "suspicious_username_pattern": 4,
}

# Score is capped at this value before tier bucketing.
SIGNAL_SCORE_MAX = 100

# Tier thresholds — see paper/methodology/signal-weights.md.
RISK_TIER_CRITICAL = 75
RISK_TIER_HIGH = 50
RISK_TIER_MODERATE = 25

# ---------------------------------------------------------------------------
# Pagination / query caps
# ---------------------------------------------------------------------------
# Conservative caps to protect the API from runaway queries in the
# dashboard. Per-endpoint overrides live in the endpoint signature.
DEFAULT_LIMIT = 50
MAX_LIMIT = 500
MAX_EXPORT_ROWS = 50_000

# ---------------------------------------------------------------------------
# Rate limiting (used by api/deps.py)
# ---------------------------------------------------------------------------
# Per-IP per-minute ceilings by endpoint class.
RATE_LIMIT_HEAVY_PER_MIN = 10     # /api/suspicious/*, compute-* endpoints
RATE_LIMIT_DEFAULT_PER_MIN = 120  # read-only endpoints; effectively unlimited

# ---------------------------------------------------------------------------
# Tweet tables — the one-source-of-truth union target
# ---------------------------------------------------------------------------
# Tables allowed when a client passes `table=...`. Keeps endpoints from
# dispatching against arbitrary tables even if SQL injection were bypassed.
ALLOWED_TWEET_TABLES = {"tweets_users_posts", "tweets_hashtags_posts"}
