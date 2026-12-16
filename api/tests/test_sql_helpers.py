"""Tests for api.helpers.sql parameterized-SQL builders."""

from __future__ import annotations

from datetime import datetime

from api.helpers.sql import compose, date_range, eq, in_, like


class TestEq:
    def test_none_yields_empty(self):
        frag, p = eq("username", None)
        assert frag == ""
        assert p == {}

    def test_empty_string_yields_empty(self):
        frag, p = eq("username", "")
        assert frag == ""
        assert p == {}

    def test_value_generates_parameterised_clause(self):
        frag, p = eq("username", "alice")
        assert "username = :" in frag
        assert " AND " in frag
        key = next(iter(p))
        assert p[key] == "alice"

    def test_keys_are_unique_per_call(self):
        _, p1 = eq("a", "x")
        _, p2 = eq("b", "y")
        assert set(p1).isdisjoint(p2)


class TestInClause:
    def test_empty_list_yields_empty(self):
        frag, p = in_("col", [])
        assert frag == ""
        assert p == {}

    def test_multi_values_all_parameterised(self):
        frag, p = in_("col", ["a", "b", "c"])
        assert frag.count(":") == 3
        assert set(p.values()) == {"a", "b", "c"}

    def test_drops_none_and_empty(self):
        frag, p = in_("col", ["a", None, "", "b"])
        assert len(p) == 2
        assert set(p.values()) == {"a", "b"}


class TestLike:
    def test_none_yields_empty(self):
        frag, _ = like("bio", None)
        assert frag == ""

    def test_pattern_passes_through(self):
        frag, p = like("bio", "%news%")
        assert "LIKE :" in frag
        assert next(iter(p.values())) == "%news%"


class TestDateRange:
    def test_no_dates_yields_empty(self):
        frag, p = date_range("posted_at", None, None)
        assert frag == ""
        assert p == {}

    def test_only_from(self):
        frag, p = date_range("posted_at", datetime(2024, 1, 1), None)
        assert ">=" in frag
        assert "<=" not in frag
        assert len(p) == 1

    def test_only_to(self):
        frag, p = date_range("posted_at", None, datetime(2024, 1, 31))
        assert "<=" in frag
        assert ">=" not in frag
        assert "23:59:59" in next(iter(p.values()))

    def test_both(self):
        frag, p = date_range(
            "posted_at", datetime(2024, 1, 1), datetime(2024, 1, 31)
        )
        assert ">=" in frag and "<=" in frag
        assert "AND" in frag
        assert len(p) == 2


class TestCompose:
    def test_skips_empty_fragments(self):
        frag, p = compose(eq("a", None), eq("b", "x"))
        assert frag.count(" AND ") == 1
        assert len(p) == 1

    def test_merges_all_params(self):
        frag, p = compose(
            eq("a", "x"),
            eq("b", "y"),
            in_("c", [1, 2]),
        )
        assert len(p) == 4
        assert frag.count(" AND ") == 3
