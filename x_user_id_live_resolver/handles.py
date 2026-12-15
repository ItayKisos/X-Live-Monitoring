"""Validation and normalization for X handles."""

from __future__ import annotations

import re
from urllib.parse import urlparse


_HANDLE_RE = re.compile(r"^[A-Za-z0-9_]{1,15}$")
_SUPPORTED_HOSTS = {"twitter.com", "www.twitter.com", "x.com", "www.x.com"}


class InvalidHandleError(ValueError):
    """Raised when a value cannot be normalized to a valid X handle."""


def normalize_handle(value: str) -> str:
    """Return a handle without ``@`` while preserving its original case."""

    candidate = value.strip()
    if not candidate:
        raise InvalidHandleError("X handle cannot be empty")

    if "://" in candidate:
        parsed = urlparse(candidate)
        if parsed.hostname is None or parsed.hostname.lower() not in _SUPPORTED_HOSTS:
            raise InvalidHandleError("Profile URL must use x.com or twitter.com")
        path_parts = [part for part in parsed.path.split("/") if part]
        if len(path_parts) != 1:
            raise InvalidHandleError("Profile URL must point directly to an X profile")
        candidate = path_parts[0]

    candidate = candidate.removeprefix("@").strip()
    if not _HANDLE_RE.fullmatch(candidate):
        raise InvalidHandleError(
            "X handle must contain 1-15 letters, digits, or underscores"
        )
    return candidate
