"""Unit tests for the ablation parameter on /api/suspicious.

Pure-logic assertions. We test the scoring helper directly (no DB
dependency) plus the endpoint validation path, since the underlying
query needs a live DB and we only care about parameter handling here.
"""

from __future__ import annotations

from api.main import _SIGNAL_WEIGHTS, _bot_score_and_tier


class TestBotScoreAblation:
    """`_bot_score_and_tier` is the core of the ablation feature."""

    def test_baseline_matches_sum_of_weights(self):
        triggered = ["posting_bursts", "comment_campaigns", "emotion_monotony"]
        expected = min(
            100,
            sum(_SIGNAL_WEIGHTS[s] for s in triggered),
        )
        score, _ = _bot_score_and_tier(triggered)
        assert score == expected

    def test_drop_signal_strictly_weakens_when_triggered(self):
        """If the user triggered the dropped signal, score must drop."""
        triggered = ["posting_bursts", "comment_campaigns", "emotion_monotony"]
        baseline, _ = _bot_score_and_tier(triggered)
        ablated, _ = _bot_score_and_tier(triggered, drop_signal="comment_campaigns")
        assert ablated < baseline
        assert baseline - ablated == _SIGNAL_WEIGHTS["comment_campaigns"]

    def test_drop_signal_is_noop_when_not_triggered(self):
        """Users who did not trigger the signal are unaffected."""
        triggered = ["posting_bursts", "emotion_monotony"]
        baseline, base_tier = _bot_score_and_tier(triggered)
        ablated, ablated_tier = _bot_score_and_tier(triggered, drop_signal="comment_campaigns")
        assert ablated == baseline
        assert ablated_tier == base_tier

    def test_score_cap_still_applied_after_drop(self):
        """Score should never exceed 100 regardless of which signal is dropped."""
        all_triggered = list(_SIGNAL_WEIGHTS.keys())
        for name in all_triggered:
            score, _ = _bot_score_and_tier(all_triggered, drop_signal=name)
            assert 0 <= score <= 100

    def test_dropping_each_signal_is_monotonic(self):
        """Dropping a single signal never raises the score."""
        triggered = list(_SIGNAL_WEIGHTS.keys())
        baseline, _ = _bot_score_and_tier(triggered)
        for name in triggered:
            ablated, _ = _bot_score_and_tier(triggered, drop_signal=name)
            assert ablated <= baseline

    def test_drop_unknown_signal_is_noop_in_helper(self):
        """Helper is lenient; validation of the *name* is the endpoint's job."""
        triggered = ["posting_bursts"]
        baseline, _ = _bot_score_and_tier(triggered)
        ablated, _ = _bot_score_and_tier(triggered, drop_signal="not_a_real_signal")
        assert ablated == baseline


class TestSuspiciousEndpointValidation:
    """Endpoint-level validation of `drop_signal`.

    We deliberately only cover the fast-fail validation path here —
    anything beyond that opens a DB connection, which is out of scope
    for unit tests (the live endpoint is exercised by the ablation
    notebook).
    """

    def test_reject_unknown_signal_name(self, client):
        resp = client.get("/api/suspicious?drop_signal=not_a_signal")
        assert resp.status_code == 400
        detail = resp.json().get("detail", "")
        assert "not_a_signal" in detail
