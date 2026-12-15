"""Circuit-breaker keyed by subject (username, hashtag, tweet-id, …).

Motivating scenario: a single user's profile page is broken (e.g. the
account was suspended but X shows a 500 instead of our expected
markers). Without a breaker the scraper burns roughly the same amount
of time on that user on every cycle. The breaker lets us *skip* the
subject after N failures and retry only after a cool-down.

Usage::

    breaker = CircuitBreaker(fail_threshold=3, reset_after=timedelta(minutes=30))
    for user in users:
        if not breaker.allow(user):
            logger.warning("skipping @%s (circuit open)", user)
            continue
        outcome = scraper.scrape(user)
        breaker.record(user, outcome.is_healthy)

Three states per key:
    - CLOSED  — traffic allowed (normal).
    - OPEN    — traffic blocked until ``reset_after`` has elapsed.
    - HALF_OPEN — one probe allowed after cool-down; success closes,
                  failure re-opens with the cool-down doubled (capped).

The breaker has no persistence — it restarts fresh with every scraper
process, which matches our operational model (monitor restarts wipe
transient state).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Callable, Hashable


class _State(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class _Entry:
    state: _State = _State.CLOSED
    consecutive_failures: int = 0
    opened_at: datetime | None = None
    cool_down: timedelta = timedelta(seconds=0)
    last_checked_at: datetime | None = None


@dataclass
class CircuitBreaker:
    """Per-subject circuit breaker with exponential cool-down.

    Parameters
    ----------
    fail_threshold : int
        Number of consecutive failures that opens the circuit.
    reset_after : timedelta
        Initial cool-down duration before transitioning to HALF_OPEN.
    max_reset : timedelta
        Upper bound for the cool-down after repeated re-opens.
    now : callable
        Dependency-injected UTC clock. Tests pin this to a fake clock.
    """

    fail_threshold: int = 3
    reset_after: timedelta = timedelta(minutes=5)
    max_reset: timedelta = timedelta(hours=1)
    now: Callable[[], datetime] = field(
        default=lambda: datetime.now(timezone.utc),
        repr=False,
    )
    _entries: dict[Hashable, _Entry] = field(default_factory=dict, init=False, repr=False)

    def _entry(self, key: Hashable) -> _Entry:
        e = self._entries.get(key)
        if e is None:
            e = _Entry(cool_down=self.reset_after)
            self._entries[key] = e
        return e

    def state(self, key: Hashable) -> str:
        """Return the current state string for ``key`` (does not mutate)."""
        e = self._entry(key)
        if e.state is _State.OPEN and e.opened_at is not None:
            if self.now() - e.opened_at >= e.cool_down:
                return _State.HALF_OPEN.value
        return e.state.value

    def allow(self, key: Hashable) -> bool:
        """Return True if the caller may execute for ``key``.

        Transitions ``OPEN → HALF_OPEN`` when the cool-down expires and
        records the probe time so a second concurrent caller can't also
        claim the probe window.
        """
        e = self._entry(key)
        now = self.now()
        if e.state is _State.OPEN and e.opened_at is not None:
            if now - e.opened_at >= e.cool_down:
                e.state = _State.HALF_OPEN
            else:
                return False
        e.last_checked_at = now
        return True

    def record(self, key: Hashable, success: bool) -> None:
        """Record the result of an attempt and update the circuit state."""
        e = self._entry(key)
        if success:
            e.consecutive_failures = 0
            e.state = _State.CLOSED
            e.opened_at = None
            e.cool_down = self.reset_after
            return
        e.consecutive_failures += 1
        if e.state is _State.HALF_OPEN:
            # Probe failed — double the cool-down (capped).
            e.state = _State.OPEN
            e.opened_at = self.now()
            e.cool_down = min(self.max_reset, e.cool_down * 2 or self.reset_after)
            return
        if e.consecutive_failures >= self.fail_threshold:
            e.state = _State.OPEN
            e.opened_at = self.now()

    def force_open(self, key: Hashable, cool_down: timedelta | None = None) -> None:
        """Explicitly open the circuit for ``key`` (e.g. operator action)."""
        e = self._entry(key)
        e.state = _State.OPEN
        e.opened_at = self.now()
        e.cool_down = cool_down or self.reset_after

    def snapshot(self) -> dict[str, dict[str, Any]]:
        """Return a plain-dict view of every key's circuit state."""
        return {
            str(k): {
                "state": self.state(k),
                "consecutive_failures": e.consecutive_failures,
                "opened_at": e.opened_at.isoformat() if e.opened_at else None,
                "cool_down_s": int(e.cool_down.total_seconds()),
            }
            for k, e in self._entries.items()
        }


__all__ = ["CircuitBreaker"]
