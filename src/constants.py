"""Centralised scraper constants.

Historically these lived inline at the top of `main.py`. Pulling them here
gives:

- One place to document the rationale for each number.
- A target for `config/config.yaml` overrides without touching code.
- Easier citations in the paper ("we hard-reset after 5 consecutive
  failures — see `src/constants.py::HARD_RESET_AFTER_FAILURES`").

All values here are the defaults; config.yaml values, when present, take
precedence at runtime.
"""

from __future__ import annotations

# ---------------------------------------------------------------------------
# Driver recovery
# ---------------------------------------------------------------------------
# How long to sleep between recovery attempts when Chrome drops the
# debug-port connection. Too low hammers the VM with Chrome restarts;
# too high delays scraping after a transient network blip.
DRIVER_RECOVERY_WAIT_SECONDS = 30

# Cap on exponential backoff during long outages. Beyond this we assume
# something's fundamentally broken and need a human.
MAX_RECOVERY_BACKOFF_SECONDS = 300

# After this many consecutive failed cycles we kill Chrome outright and
# let systemd/supervisord bring it back. Chosen from pilot runs where
# 5 failures correlated with unrecoverable profile corruption.
HARD_RESET_AFTER_FAILURES = 5

# ---------------------------------------------------------------------------
# Change detection
# ---------------------------------------------------------------------------
# Minimum tweet length we classify edits on — shorter tweets have too
# little signal to reliably distinguish truncation-vs-rewrite.
MIN_TWEET_LENGTH_FOR_EDIT_CHECK = 10

# Normalised edit-distance band ceilings (see
# `src/scraper/change_detection.classify_change`).
EDIT_BAND_TRUNCATION = 0.02
EDIT_BAND_MINOR = 0.2
EDIT_BAND_SUBSTANTIAL = 0.6
# Anything above EDIT_BAND_SUBSTANTIAL is a major_rewrite.

# ---------------------------------------------------------------------------
# Coordination detection
# ---------------------------------------------------------------------------
# Window within which two posts count as "co-occurring" for the
# temporal_coordination signal. Chosen from literature on bot-ring
# detection (≤5 min is the common default).
TEMPORAL_COORDINATION_WINDOW_SECONDS = 5 * 60

# Minimum fraction of a user's posts that must fall in a synchronised
# window for the signal to fire. Below this threshold is noise.
TEMPORAL_COORDINATION_SYNC_RATIO = 0.25

# Content repetition: count a tweet as repeated if normalised text matches
# >= this many other posts within MATCH_WINDOW_DAYS.
CONTENT_REPETITION_MIN_REPEATS = 3
CONTENT_REPETITION_MATCH_WINDOW_DAYS = 30

# ---------------------------------------------------------------------------
# Risk scoring
# ---------------------------------------------------------------------------
# Score thresholds used to bucket users into risk tiers. These are ordinal
# buckets, not calibrated probabilities — see
# paper/methodology/signal-weights.md.
RISK_TIER_CRITICAL = 75
RISK_TIER_HIGH = 50
RISK_TIER_MODERATE = 25
