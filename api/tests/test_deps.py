"""Tests for api.deps (auth + rate-limit dependencies)."""

from __future__ import annotations

import importlib
import os

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


def _fresh_deps(api_key: str = ""):
    """Reload api.deps so `_API_KEY` picks up the patched env var."""
    os.environ["X_API_KEY"] = api_key
    import api.deps as deps

    return importlib.reload(deps)


def _make_app(deps_mod, rpm: int | None = None):
    app = FastAPI()

    if rpm is None:

        @app.get("/whoami")
        def _whoami(_: None = __import__("fastapi").Depends(deps_mod.require_api_key)):
            return {"ok": True}

    else:
        from fastapi import Depends

        @app.get("/whoami")
        def _whoami(
            _: None = Depends(deps_mod.require_api_key),
            __: None = Depends(deps_mod.rate_limit(rpm)),
        ):
            return {"ok": True}

    return TestClient(app)


class TestRequireApiKey:
    def test_disabled_when_env_unset(self):
        deps = _fresh_deps("")
        client = _make_app(deps)
        r = client.get("/whoami")
        assert r.status_code == 200

    def test_rejects_when_header_missing(self):
        deps = _fresh_deps("s3cret")
        client = _make_app(deps)
        r = client.get("/whoami")
        assert r.status_code == 401

    def test_rejects_on_mismatch(self):
        deps = _fresh_deps("s3cret")
        client = _make_app(deps)
        r = client.get("/whoami", headers={"X-API-Key": "wrong"})
        assert r.status_code == 401

    def test_accepts_on_match(self):
        deps = _fresh_deps("s3cret")
        client = _make_app(deps)
        r = client.get("/whoami", headers={"X-API-Key": "s3cret"})
        assert r.status_code == 200


class TestRateLimit:
    def test_allows_up_to_limit(self):
        deps = _fresh_deps("")
        client = _make_app(deps, rpm=3)
        # Reset the shared bucket so prior tests don't leak in.
        deps._BUCKETS.clear()
        for _ in range(3):
            r = client.get("/whoami")
            assert r.status_code == 200

    def test_rejects_over_limit(self):
        deps = _fresh_deps("")
        client = _make_app(deps, rpm=2)
        deps._BUCKETS.clear()
        assert client.get("/whoami").status_code == 200
        assert client.get("/whoami").status_code == 200
        r = client.get("/whoami")
        assert r.status_code == 429
        assert "Rate limit" in r.json()["detail"]

    def test_zero_disables_limit(self):
        deps = _fresh_deps("")
        client = _make_app(deps, rpm=0)
        deps._BUCKETS.clear()
        for _ in range(10):
            assert client.get("/whoami").status_code == 200


@pytest.fixture(autouse=True)
def _restore_env():
    prev = os.environ.get("X_API_KEY")
    yield
    if prev is None:
        os.environ.pop("X_API_KEY", None)
    else:
        os.environ["X_API_KEY"] = prev
    # Put the module back to a neutral state for other tests.
    _fresh_deps("")
