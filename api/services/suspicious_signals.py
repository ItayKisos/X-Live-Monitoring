"""Bot-detection signal weights and scoring.

Extracted from api/main.py so the per-signal weights, severity tiers, and
composite scoring rules live in a single, importable module. The actual
signal SQL still lives in ``api.main.get_suspicious_activity`` for now —
splitting each signal into its own module is a follow-up that can happen
incrementally without breaking callers, since they only need the
``SIGNAL_WEIGHTS``, ``SIGNAL_SPECS``, and ``bot_score_and_tier`` symbols
exposed here.

Weights are defended in paper/methodology/signal-weights.md.
"""

from __future__ import annotations

from typing import Optional


SIGNAL_WEIGHTS: dict[str, int] = {
    # CRITICAL (weight 20)
    "comment_campaigns": 20,
    # HIGH (weight 15)
    "posting_bursts": 15,
    "new_account_high_activity": 15,
    "high_hate_aggression": 15,
    "engagement_anomaly": 15,
    "content_repetition": 15,
    "temporal_coordination": 15,
    "amplification_ring": 15,
    # MEDIUM (weight 8)
    "low_sentiment_variance": 8,
    "emotion_monotony": 8,
    "regular_posting_times": 8,
    "chameleon_users": 8,
    "hashtag_stuffing": 8,
    "url_spam_ratio": 8,
    # LOW (weight 4)
    "suspicious_follower_ratio": 4,
    "high_edit_delete_rate": 4,
    "frequent_username_changes": 4,
    "suspicious_username_pattern": 4,
}


# Severity is derived from the weight; exposed as a flat lookup so future
# per-signal modules don't need to recompute it. Risk tiers below are the
# composite-score buckets used by the dashboard.
def severity_for(weight: int) -> str:
    if weight >= 20:
        return "critical"
    if weight >= 15:
        return "high"
    if weight >= 8:
        return "medium"
    return "low"


SIGNAL_SEVERITIES: dict[str, str] = {
    name: severity_for(w) for name, w in SIGNAL_WEIGHTS.items()
}


# Composite score thresholds used to bucket users into risk tiers. Kept in
# one place so the dashboard's tier filter and the API's tier classification
# can never drift.
RISK_TIER_THRESHOLDS: tuple[tuple[int, str], ...] = (
    (75, "critical"),
    (50, "high"),
    (25, "moderate"),
)


def bot_score_and_tier(
    triggered_signals: list[str],
    drop_signal: Optional[str] = None,
) -> tuple[int, str]:
    """Return ``(composite_score, risk_tier)`` for a user.

    ``drop_signal`` is used by the ablation endpoint: the named signal's
    weight is excluded from the sum even if the user triggered it, but
    tier thresholds stay identical so Kendall τ against the baseline is
    meaningful. See paper/methodology/signal-weights.md.
    """
    contributing = [s for s in triggered_signals if s != drop_signal]
    score = min(100, sum(SIGNAL_WEIGHTS.get(s, 0) for s in contributing))
    for threshold, tier in RISK_TIER_THRESHOLDS:
        if score >= threshold:
            return score, tier
    return score, "low"
