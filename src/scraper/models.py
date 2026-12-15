"""
Shared data models for the scraper modules.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional, Tuple


class ScrapeOutcome(str, Enum):
    """Classification of a single scrape attempt.

    Every scraper method returning ``(outcome, payload)`` uses one of
    these values. Persisted as-is into ``scraper_metrics_<suffix>.notes``
    and emitted as a Prometheus counter label.

    Members
    -------
    SUCCESS
        Data was found and extracted.
    NO_NEW_CONTENT
        The page loaded cleanly but there was nothing new to capture
        (e.g. search returned "No results", or the user has no tweets
        newer than ``start_time``). Healthy, not a failure.
    RATE_LIMITED
        X.com returned a throttle/blank page. Caller should back off.
    DOM_CHANGED
        The page loaded but expected selectors are missing. Likely X
        changed their markup — the scraper needs human attention.
    POST_UNAVAILABLE
        X showed a not-found or unavailable notice for a post.
    LOGIN_REQUIRED
        The page shows a login prompt or redirected to /login. Chrome
        debug session is no longer authenticated.
    DRIVER_CRASH
        Selenium raised ``WebDriverException`` or the driver became
        unresponsive. Caller should trigger driver recovery.
    NETWORK_ERROR
        Connectivity / DNS / timeout error or a generic X retry/error page.
    UNKNOWN
        Failure we could not classify. Treated as UNKNOWN rather than
        guessed so operators can investigate the raw exception.
    """

    SUCCESS = "success"
    NO_NEW_CONTENT = "no_new_content"
    RATE_LIMITED = "rate_limited"
    DOM_CHANGED = "dom_changed"
    POST_UNAVAILABLE = "post_unavailable"
    LOGIN_REQUIRED = "login_required"
    DRIVER_CRASH = "driver_crash"
    NETWORK_ERROR = "network_error"
    UNKNOWN = "unknown"

    @property
    def is_success(self) -> bool:
        return self is ScrapeOutcome.SUCCESS

    @property
    def is_healthy(self) -> bool:
        """Success or a healthy empty response — caller should not retry."""
        return self in (ScrapeOutcome.SUCCESS, ScrapeOutcome.NO_NEW_CONTENT)

    @property
    def is_transient(self) -> bool:
        """Retrying later might succeed."""
        return self in (
            ScrapeOutcome.RATE_LIMITED,
            ScrapeOutcome.DRIVER_CRASH,
            ScrapeOutcome.NETWORK_ERROR,
        )

    @property
    def needs_operator(self) -> bool:
        """Retrying without operator action will keep failing."""
        return self in (ScrapeOutcome.LOGIN_REQUIRED, ScrapeOutcome.DOM_CHANGED)


@dataclass(eq=True, frozen=True)
class Tweet:
    """
    Represents a tweet scraped from Twitter.
    """

    ID: Optional[str]
    author: Optional[str]
    fullName: Optional[str]
    content: Optional[str]
    timestamp: Optional[str]
    retweets: Optional[str]
    likes: Optional[str]
    hashtag: Optional[str]
    views: Optional[str]
    comments: Optional[str]
    bookmarks: Optional[str]
    image_url: Optional[str]
    video_url: Optional[str] = None
    video_preview_image_url: Optional[str] = None
    hashtags: Tuple[str, ...] = field(default_factory=tuple)
    url: Optional[str] = None
    is_reply: bool = False
    in_reply_to: Optional[str] = None
    is_retweet: bool = False
    retweeted_by: Optional[str] = None


@dataclass(eq=True, frozen=True)
class UserDetail:
    """
    Represents a scraped user entry (followers/following).
    """

    author: str


@dataclass(eq=True, frozen=True)
class UserProfile:
    """
    Represents a scraped user profile.
    """

    username: str
    full_name: Optional[str]
    bio: Optional[str]
    followers: Optional[str]
    following: Optional[str]
    location: Optional[str]
    website: Optional[str]
    verified: bool
    profile_image_url: Optional[str]
    banner_url: Optional[str]
    total_posts: Optional[str]
    account_created_at: Optional[str] = None
    username_changes_count: Optional[int] = None
    last_username_change: Optional[str] = None
