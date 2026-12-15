"""Exponential backoff + jitter helpers for scraper retries.

Two cooperating primitives:

- :func:`exponential_backoff` — pure function, returns the next sleep
  duration in seconds for an attempt count. Deterministic in tests via
  the optional ``rng`` argument.
- :class:`Backoff` — stateful helper that tracks ``consecutive_failures``
  so callers can ``yield_attempts()`` over a retry budget.

Jitter strategy is "decorrelated jitter" (AWS recommendation):

    delay = min(cap, random_between(base, previous_delay * factor))

which spreads retries better than pure exponential under load and
avoids synchronized retry storms across workers.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Callable, Iterable


def exponential_backoff(
    attempt: int,
    *,
    base_seconds: float = 1.0,
    factor: float = 2.0,
    cap_seconds: float = 300.0,
    jitter: str = "decorrelated",
    previous_delay: float = 0.0,
    rng: Callable[[float, float], float] | None = None,
) -> float:
    """Return the number of seconds to sleep before ``attempt``.

    Parameters
    ----------
    attempt : int
        1-indexed attempt number. ``attempt=1`` returns the initial
        delay, ``attempt=2`` the next one, and so on.
    base_seconds : float
        Minimum delay. Also the starting point for decorrelated jitter.
    factor : float
        Growth factor per attempt.
    cap_seconds : float
        Hard ceiling — no delay will exceed this.
    jitter : str
        ``"decorrelated"`` (default) - random in [base, prev_delay*factor].
        ``"full"``                   - random in [0, base*factor**(n-1)].
        ``"equal"``                  - half fixed, half random.
        ``"none"``                   - deterministic ``base * factor**(n-1)``.
    previous_delay : float
        The delay used on the previous attempt (required for
        ``"decorrelated"`` jitter).
    rng : callable, optional
        Injected random function ``rng(lo, hi) -> float``. Use in tests
        to pin the output.
    """
    attempt = max(1, int(attempt))
    if attempt == 1 and previous_delay == 0.0 and jitter == "decorrelated":
        # First attempt: seed with base.
        return min(cap_seconds, base_seconds)

    rng = rng or random.uniform
    if jitter == "none":
        delay = base_seconds * (factor ** (attempt - 1))
    elif jitter == "full":
        delay = rng(0.0, base_seconds * (factor ** (attempt - 1)))
    elif jitter == "equal":
        exp = base_seconds * (factor ** (attempt - 1))
        delay = exp / 2.0 + rng(0.0, exp / 2.0)
    else:  # decorrelated (default)
        lo = base_seconds
        hi = max(base_seconds, previous_delay * factor)
        delay = rng(lo, hi)
    return max(0.0, min(cap_seconds, delay))


@dataclass
class Backoff:
    """Stateful exponential backoff with decorrelated jitter.

    Example::

        bo = Backoff(base=2.0, cap=300.0)
        while True:
            outcome = scraper.scrape(...)
            if outcome.is_success:
                bo.reset()
                break
            if not bo.sleep_next():
                raise RuntimeError("retry budget exhausted")
    """

    base: float = 1.0
    factor: float = 2.0
    cap: float = 300.0
    max_attempts: int | None = 6
    jitter: str = "decorrelated"
    rng: Callable[[float, float], float] = field(default=random.uniform, repr=False)
    sleeper: Callable[[float], None] = field(default=time.sleep, repr=False)
    attempts: int = 0
    _last_delay: float = 0.0

    def next_delay(self) -> float | None:
        """Return the next delay, or ``None`` if the budget is exhausted."""
        if self.max_attempts is not None and self.attempts >= self.max_attempts:
            return None
        self.attempts += 1
        delay = exponential_backoff(
            self.attempts,
            base_seconds=self.base,
            factor=self.factor,
            cap_seconds=self.cap,
            jitter=self.jitter,
            previous_delay=self._last_delay,
            rng=self.rng,
        )
        self._last_delay = delay
        return delay

    def sleep_next(self) -> bool:
        """Sleep for the next delay. Returns ``False`` if budget exhausted."""
        delay = self.next_delay()
        if delay is None:
            return False
        self.sleeper(delay)
        return True

    def reset(self) -> None:
        self.attempts = 0
        self._last_delay = 0.0

    def iter_attempts(self) -> Iterable[float]:
        """Yield delay seconds until the retry budget is exhausted."""
        while True:
            delay = self.next_delay()
            if delay is None:
                return
            yield delay


__all__ = ["Backoff", "exponential_backoff"]
