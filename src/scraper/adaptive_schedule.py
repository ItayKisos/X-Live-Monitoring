"""Adaptive scheduling: demote subjects that keep hitting bad outcomes.

Why:
  X rate-limits per-session, not per-subject. When we hit RATE_LIMITED
  scraping @alice twice in a row we don't want to blindly try @alice
  again on the next cycle — we want to delay her so the session has
  room to scrape everyone else and so the next @alice probe happens
  *after* the session has cooled off.

How:
  - ``record(subject, outcome)`` increments per-subject counters.
  - ``penalty(subject)`` returns how many cycles to skip this subject.
  - ``should_skip(subject)`` flips True once the demotion threshold is
    reached and the penalty budget hasn't expired.
  - ``tick()`` is called once per cycle to burn one unit off every
    outstanding penalty.

The module is intentionally lightweight and in-memory: restarting the
monitor wipes state, which matches how the rest of the runtime behaves
(``TabPool``, circuit breakers, etc.).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Hashable

from .models import ScrapeOutcome


# Outcomes that count as a "demotion hit". These are the scenarios
# where continued traffic to the same subject is either wasteful
# (RATE_LIMITED) or actively harmful (DOM_CHANGED increases bad-parse
# risk; NETWORK_ERROR on one subject rarely affects others).
_DEMOTE_OUTCOMES: frozenset[ScrapeOutcome] = frozenset(
    {
        ScrapeOutcome.RATE_LIMITED,
        ScrapeOutcome.DOM_CHANGED,
        ScrapeOutcome.NETWORK_ERROR,
        ScrapeOutcome.DRIVER_CRASH,
    }
)


@dataclass
class _State:
    consecutive_bad: int = 0
    total_bad: int = 0
    skip_remaining: int = 0
    demotion_level: int = 0


@dataclass
class AdaptiveSchedule:
    """Per-subject demotion policy.

    Parameters
    ----------
    demote_threshold : int
        How many consecutive bad outcomes trigger a demotion.
    initial_skip : int
        Cycles to skip on the first demotion.
    max_skip : int
        Hard cap on cycles-to-skip after repeated demotions (exponential).
    """

    demote_threshold: int = 2
    initial_skip: int = 1
    max_skip: int = 8
    _states: dict[Hashable, _State] = field(default_factory=dict, init=False)

    def _state(self, subject: Hashable) -> _State:
        s = self._states.get(subject)
        if s is None:
            s = _State()
            self._states[subject] = s
        return s

    def record(self, subject: Hashable, outcome: Any) -> bool:
        """Record an outcome. Returns True when a new demotion fires."""
        s = self._state(subject)
        try:
            outcome_enum = ScrapeOutcome(outcome) if not isinstance(outcome, ScrapeOutcome) else outcome
        except Exception:
            outcome_enum = None
        if outcome_enum in _DEMOTE_OUTCOMES:
            s.consecutive_bad += 1
            s.total_bad += 1
            if s.consecutive_bad >= self.demote_threshold:
                s.demotion_level += 1
                penalty = min(
                    self.max_skip,
                    self.initial_skip * (2 ** (s.demotion_level - 1)),
                )
                s.skip_remaining = max(s.skip_remaining, penalty)
                s.consecutive_bad = 0
                return True
            return False

        if outcome_enum is not None and outcome_enum.is_healthy:
            # Healthy signal clears the consecutive counter and decays
            # the demotion level so a subject can recover over time.
            s.consecutive_bad = 0
            if s.demotion_level > 0:
                s.demotion_level -= 1
        return False

    def should_skip(self, subject: Hashable) -> bool:
        return self._state(subject).skip_remaining > 0

    def penalty(self, subject: Hashable) -> int:
        return self._state(subject).skip_remaining

    def tick(self) -> None:
        """Burn one cycle off every outstanding skip budget.

        Call this once per cycle *after* the cycle's scraping work is
        done so subjects that were skipped this cycle stay skipped
        through the current sleep.
        """
        for s in self._states.values():
            if s.skip_remaining > 0:
                s.skip_remaining -= 1

    def clear(self, subject: Hashable) -> None:
        self._states.pop(subject, None)

    def snapshot(self) -> dict[str, dict[str, int]]:
        return {
            str(k): {
                "consecutive_bad": s.consecutive_bad,
                "total_bad": s.total_bad,
                "skip_remaining": s.skip_remaining,
                "demotion_level": s.demotion_level,
            }
            for k, s in self._states.items()
        }


__all__ = ["AdaptiveSchedule"]
