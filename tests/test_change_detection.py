"""Unit tests for src.scraper.change_detection.

These assertions lock in the artifact heuristics against the bilingual
(Hebrew + English) traffic the scraper sees in production. Any change to
the thresholds should come with an updated test here.
"""

from __future__ import annotations

import pytest

from src.scraper.change_detection import (
    classify_change,
    classify_change_category,
    diff_text,
    is_translation_artifact,
    is_truncation_artifact,
    normalize_for_edit_check,
    word_overlap,
)


class TestIsTruncationArtifact:
    def test_empty_either_side_is_not_artifact(self):
        assert is_truncation_artifact("", "hello") is False
        assert is_truncation_artifact("hello", "") is False

    def test_prefix_is_truncation(self):
        prev = "Breaking news from the middle east"
        curr = "Breaking news from the middle"
        assert is_truncation_artifact(prev, curr)

    def test_suffix_is_truncation_via_ellipsis(self):
        prev = "Watch the full speech here…"
        curr = "Watch the full speech here now live"
        assert is_truncation_artifact(prev, curr)

    def test_genuine_edit_is_not_artifact(self):
        prev = "Today is going to be a great day"
        curr = "Today was a terrible day"
        assert is_truncation_artifact(prev, curr) is False

    def test_url_protocol_difference_is_artifact(self):
        prev = "See report https://example.com/report"
        curr = "See report example.com/report"
        assert is_truncation_artifact(prev, curr)

    def test_same_hashtags_small_url_change_is_artifact(self):
        prev = "Big news today #Gaza https://t.co/abc"
        curr = "Big news today #Gaza https://t.co/def"
        assert is_truncation_artifact(prev, curr)


class TestIsTranslationArtifact:
    def test_empty_inputs(self):
        assert is_translation_artifact("", "hello") is False
        assert is_translation_artifact("hello", "") is False

    def test_hebrew_to_english_translation_is_artifact(self):
        prev = "החברות הכלכליות של ישראל עם סעודיה מתקדמות"
        curr = "Israel Saudi Arabia economic ties advance"
        # Different scripts + low overlap → translation artifact
        assert is_translation_artifact(prev, curr)

    def test_identical_text_is_not_translation(self):
        assert is_translation_artifact("same text", "same text") is False

    def test_same_language_edit_is_not_translation(self):
        prev = "I love pizza and pasta"
        curr = "I love pasta and pizza"
        assert is_translation_artifact(prev, curr) is False


class TestClassifyChangeCategory:
    def test_none_inputs_default_to_genuine(self):
        assert classify_change_category(None, "hello") == "genuine_edit"
        assert classify_change_category("hello", None) == "genuine_edit"

    def test_truncation_wins(self):
        assert classify_change_category("Full text here", "Full text") == "url_artifact"

    def test_translation_is_detected(self):
        assert (
            classify_change_category(
                "החברות הכלכליות של ישראל עם סעודיה מתקדמות",
                "Israel Saudi Arabia economic ties advance",
            )
            == "translation_artifact"
        )

    def test_genuine_edit(self):
        assert (
            classify_change_category(
                "I went to the store yesterday",
                "I stayed home yesterday because of the weather",
            )
            == "genuine_edit"
        )


class TestClassifyChange:
    def test_empty_prev_is_significant(self):
        dist, norm, cls = classify_change(None, "new text")
        assert dist == 0
        assert cls == "significant_edit"

    def test_identical_is_truncation_band(self):
        dist, norm, cls = classify_change("hello world", "hello world")
        assert dist == 0
        assert cls == "truncation_artifact"

    @pytest.mark.parametrize(
        "a, b, expected",
        [
            # 1 char / 11 chars = 0.09 → minor_edit band
            ("hello world", "hello worl", "minor_edit"),
            # 1 char / 20 chars = 0.05 → minor_edit band
            ("the quick brown fox", "the quick brown foxx", "minor_edit"),
            # Identical long prefix, 1 char diff in 100 chars = 0.01 → truncation
            ("x" * 100, "x" * 99 + "y", "truncation_artifact"),
            # Completely different strings → major_rewrite
            ("x" * 50, "y" * 50, "major_rewrite"),
        ],
    )
    def test_bands(self, a, b, expected):
        _, _, cls = classify_change(a, b)
        assert cls == expected


class TestNormalizeForEditCheck:
    def test_zero_width_stripped(self):
        assert normalize_for_edit_check("hello\u200bworld") == "helloworld"

    def test_ellipsis_collapsed_to_space(self):
        out = normalize_for_edit_check("text here\u2026 more")
        assert "\u2026" not in out

    def test_protocol_stripped(self):
        out = normalize_for_edit_check("https://example.com/page")
        assert not out.startswith("https://")


class TestWordOverlap:
    def test_empty(self):
        assert word_overlap(None, "hello") == 0.0
        assert word_overlap("hello", "") == 0.0

    def test_full_overlap(self):
        assert word_overlap("cats and dogs", "cats and dogs") == pytest.approx(1.0)

    def test_stopwords_excluded(self):
        # "and", "the", "is" are all stopwords — actual content differs
        assert word_overlap("the cat is here", "the dog is here") < 1.0


class TestDiffText:
    def test_no_diff_for_equal(self):
        assert diff_text("a\nb", "a\nb") == ""

    def test_unified_diff_format(self):
        d = diff_text("hello\nworld", "hello\nplanet")
        assert "world" in d
        assert "planet" in d
