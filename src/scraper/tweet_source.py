"""Tweet-source interface for unit testing.

The scraper's heavy lifting currently lives in Selenium code that can't
run without Chrome. That blocks unit-testing the parsing and classification
pipeline.

This module defines a thin Protocol (`TweetSource`) plus a `FakeTweetSource`
that tests can feed with canned timelines. Real code keeps using
`SearchScrapper` / `UserProfileScraper`; tests pass a fake in instead.

Usage in tests:

    from src.scraper.tweet_source import FakeTweetSource

    src = FakeTweetSource({
        "someuser": [{"id": "1", "text": "hello world"}],
    })
    tweets = src.get_user_timeline("someuser")
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol


class TweetSource(Protocol):
    """Anything that can hand the monitor a list of tweet dicts."""

    def get_user_timeline(self, username: str) -> list[dict]: ...

    def get_hashtag_timeline(self, hashtag: str) -> list[dict]: ...


@dataclass
class FakeTweetSource:
    """In-memory implementation for tests.

    Expected shape of each tweet dict matches what the rest of the monitor
    consumes: `id`, `text`, `posted_at`, `username`, `source`, etc. Tests
    only need to fill the fields they assert against.
    """

    user_timelines: dict[str, list[dict]] = field(default_factory=dict)
    hashtag_timelines: dict[str, list[dict]] = field(default_factory=dict)

    def get_user_timeline(self, username: str) -> list[dict]:
        return list(self.user_timelines.get(username, []))

    def get_hashtag_timeline(self, hashtag: str) -> list[dict]:
        return list(self.hashtag_timelines.get(hashtag, []))

    def add_user_tweet(self, username: str, tweet: dict) -> None:
        self.user_timelines.setdefault(username, []).append(tweet)

    def add_hashtag_tweet(self, hashtag: str, tweet: dict) -> None:
        self.hashtag_timelines.setdefault(hashtag, []).append(tweet)
