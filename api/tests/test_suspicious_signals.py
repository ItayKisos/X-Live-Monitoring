"""Unit tests for the suspicious-signal scoring registry."""

from __future__ import annotations

from api.services.suspicious_signals import (
    SIGNAL_WEIGHTS,
    SIGNAL_SEVERITIES,
    bot_score_and_tier,
    severity_for,
)


class TestSeverityForWeight:
    def test_critical_at_20(self):
        assert severity_for(20) == "critical"

    def test_high_at_15(self):
        assert severity_for(15) == "high"

    def test_medium_at_8(self):
        assert severity_for(8) == "medium"

    def test_low_at_4(self):
        assert severity_for(4) == "low"


class TestSignalRegistry:
    def test_all_signals_have_severity(self):
        for name in SIGNAL_WEIGHTS:
            assert name in SIGNAL_SEVERITIES

    def test_known_critical_signal(self):
        assert SIGNAL_SEVERITIES["comment_campaigns"] == "critical"

    def test_known_low_signal(self):
        assert SIGNAL_SEVERITIES["suspicious_follower_ratio"] == "low"


class TestBotScoreAndTier:
    def test_no_signals_is_low(self):
        score, tier = bot_score_and_tier([])
        assert score == 0
        assert tier == "low"

    def test_score_is_capped_at_100(self):
        score, _ = bot_score_and_tier(list(SIGNAL_WEIGHTS.keys()))
        assert score == 100

    def test_tier_thresholds(self):
        # 25 → moderate, 50 → high, 75 → critical (boundary inclusive)
        assert bot_score_and_tier(["high_edit_delete_rate"])[1] == "low"           # 4
        assert bot_score_and_tier(["high_edit_delete_rate"] * 7)[1] == "moderate"  # 28
        assert bot_score_and_tier(
            ["posting_bursts", "engagement_anomaly", "content_repetition", "low_sentiment_variance"]
        )[1] == "high"  # 15+15+15+8 = 53
        assert bot_score_and_tier(
            ["comment_campaigns", "posting_bursts", "engagement_anomaly", "content_repetition", "high_hate_aggression"]
        )[1] == "critical"  # 20+15*4 = 80

    def test_drop_signal_excludes_weight(self):
        full = bot_score_and_tier(["comment_campaigns", "posting_bursts"])
        dropped = bot_score_and_tier(
            ["comment_campaigns", "posting_bursts"], drop_signal="comment_campaigns"
        )
        assert full[0] - dropped[0] == SIGNAL_WEIGHTS["comment_campaigns"]

    def test_unknown_signal_contributes_zero(self):
        score, _ = bot_score_and_tier(["not_a_real_signal"])
        assert score == 0
