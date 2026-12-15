"""Golden-file regression tests for edit-change classification.

Purpose
-------
Lock in concrete ``(prev, curr) -> category`` behaviour using examples
drawn from production traffic. This catches the subtle-but-breaking
classifier drift that unit tests miss — e.g. a refactor in
:mod:`src.scraper.change_detection` subtly relaxing a truncation
threshold and re-classifying thousands of historical rows from
``url_artifact`` to ``genuine_edit``.

Golden file
-----------
``tests/fixtures/change_classification_golden.json`` — each entry has:

    - ``id``: stable short name used in test output.
    - ``prev`` / ``curr``: the two texts.
    - ``expected_category``: one of the four classifier outputs
      (``url_artifact``, ``capture_artifact``, ``translation_artifact``,
      ``genuine_edit``).
    - ``note``: free-text rationale for reviewers.

When updating the classifier intentionally, update the golden file in
the same PR and explain the shift in the commit message.

Duplicate-entry detection is also enforced so a careless copy-paste
doesn't accidentally add the same case twice.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from src.scraper.change_detection import classify_change_category

GOLDEN = Path(__file__).parent / "fixtures" / "change_classification_golden.json"


def _load_cases() -> list[dict]:
    with GOLDEN.open(encoding="utf-8") as f:
        cases = json.load(f)
    assert isinstance(cases, list), "golden file must be a JSON list"
    return cases


def test_golden_file_exists():
    assert GOLDEN.exists(), f"Missing golden fixture: {GOLDEN}"


def test_golden_file_has_cases():
    cases = _load_cases()
    assert len(cases) >= 10, "golden file should carry at least 10 anchors"


def test_golden_case_ids_unique():
    ids = [c["id"] for c in _load_cases()]
    assert len(ids) == len(set(ids)), f"duplicate case ids in golden file: {ids}"


def test_golden_expected_category_is_valid():
    valid = {"url_artifact", "capture_artifact", "translation_artifact", "genuine_edit"}
    for case in _load_cases():
        assert case["expected_category"] in valid, (
            f"case {case['id']} has invalid expected_category "
            f"{case['expected_category']!r}"
        )


@pytest.mark.parametrize("case", _load_cases(), ids=lambda c: c["id"])
def test_classify_change_category_matches_golden(case: dict) -> None:
    got = classify_change_category(case["prev"], case["curr"])
    assert got == case["expected_category"], (
        f"case {case['id']}: expected {case['expected_category']!r} "
        f"but got {got!r}\n  prev={case['prev']!r}\n  curr={case['curr']!r}"
    )


def test_null_short_circuits_return_genuine_edit():
    """Safety net: either side being None must never crash the classifier."""
    assert classify_change_category(None, None) == "genuine_edit"
    assert classify_change_category(None, "x") == "genuine_edit"
    assert classify_change_category("x", None) == "genuine_edit"
