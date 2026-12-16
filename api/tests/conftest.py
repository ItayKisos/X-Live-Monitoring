"""Shared test fixtures for API tests."""

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def client():
    """Create a TestClient for the FastAPI app."""
    from api.main import app
    return TestClient(app)
