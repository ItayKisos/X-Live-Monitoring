"""
Configuration loading utilities.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional
import json
import os

try:
    import yaml
except ImportError:  # pragma: no cover - optional dependency
    yaml = None


@dataclass
class DatabaseConfig:
    """
    Database configuration.
    """

    enabled: bool = False
    url: Optional[str] = None
    table_suffix: str = "live"


@dataclass
class ScraperConfig:
    """
    Dataclass capturing runtime configuration.
    """

    hashtags: List[str] = field(default_factory=list)
    users: List[str] = field(default_factory=list)
    profile_users: List[str] = field(default_factory=list)
    output_dir: Path = Path("data")
    chrome_debug_address: str = "127.0.0.1:9222"
    max_tweets_per_query: int = 50
    hashtag_batch_size: int = 3
    monitor_interval_seconds: int = 60
    hashtags_worker_enabled: bool = True
    hashtags_worker_interval_seconds: Optional[int] = None
    users_worker_enabled: bool = True
    users_worker_interval_seconds: Optional[int] = None
    x_id_enrichment_enabled: bool = True
    post_changes_worker_enabled: bool = False
    post_changes_worker_interval_seconds: Optional[int] = None
    scrape_user_posts: bool = True
    scrape_hashtag_posts: bool = True
    # Visit each monitored user's profile timeline once per cycle to harvest
    # reposts/retweets (X's `(from:user)` search hides them, so they're
    # invisible to the regular user-tweet pass). Limited to a small slice
    # of the timeline to keep the extra navigation cost minimal.
    scrape_user_reposts: bool = True
    user_reposts_max_tweets: int = 30
    max_comments_per_post: int = 500
    max_post_checks_per_cycle: int = 20
    change_check_first_days: int = 1
    change_check_early_days: int = 7
    change_check_late_days: int = 30
    parallel_tabs: int = 1
    # Stamped on every new sentiment/feature row so paper figures can
    # slice results by taxonomy version. See
    # paper/methodology/taxonomy-versioning.md.
    taxonomy_version: Optional[str] = None
    # When True, profile-scrape users admitted from hashtag collection,
    # not just the static config.profile_users list.
    # The forced-snapshot rotation handles cadence (~27 users/cycle for 13K).
    profile_all_clustered_users: bool = True
    profile_discovery_min_daily_posts: int = 3
    db: DatabaseConfig = field(default_factory=DatabaseConfig)


def _validated_int(data: Dict[str, Any], key: str, default: int) -> int:
    value = data.get(key, default)
    try:
        result = int(value)
        if result < 0:
            raise ValueError(f"must be non-negative")
        return result
    except (ValueError, TypeError) as e:
        raise ValueError(f"Config '{key}' must be a valid non-negative integer, got '{value}': {e}")


def _validated_optional_int(data: Dict[str, Any], key: str) -> Optional[int]:
    value = data.get(key)
    if value is None or value == "":
        return None
    return _validated_int(data, key, 0)


def load_config(config_path: Optional[Path] = None) -> ScraperConfig:
    """
    Loads configuration from YAML/JSON if available, otherwise environment defaults.
    """

    data: Dict[str, Any] = {}
    config_path = config_path or _default_config_path()

    if config_path and config_path.exists():
        if config_path.suffix in {".yaml", ".yml"}:
            if yaml is None:
                raise RuntimeError(
                    "PyYAML is required to load YAML config files. Install it with `pip install pyyaml`."
                )
            with config_path.open("r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}
        else:
            with config_path.open("r", encoding="utf-8") as f:
                data = json.load(f)

    if not data:
        data = _load_from_env()

    db_data = data.get("db", {}) or {}
    db_enabled = _as_bool(db_data.get("enabled", False))
    post_changes_worker_enabled = db_enabled and _as_bool(
        data.get("post_changes_worker_enabled"),
        default=True,
    )

    return ScraperConfig(
        hashtags=data.get("hashtags", []),
        users=data.get("users", []),
        profile_users=data.get("profile_users", []),
        output_dir=Path(data.get("output_dir", "data")),
        chrome_debug_address=data.get("chrome_debug_address", "127.0.0.1:9222"),
        max_tweets_per_query=_validated_int(data, "max_tweets_per_query", 50),
        hashtag_batch_size=_validated_int(data, "hashtag_batch_size", 3),
        monitor_interval_seconds=_validated_int(data, "monitor_interval_seconds", 60),
        hashtags_worker_enabled=_as_bool(data.get("hashtags_worker_enabled", True)),
        hashtags_worker_interval_seconds=_validated_optional_int(
            data, "hashtags_worker_interval_seconds"
        ),
        users_worker_enabled=_as_bool(data.get("users_worker_enabled", True)),
        users_worker_interval_seconds=_validated_optional_int(
            data, "users_worker_interval_seconds"
        ),
        x_id_enrichment_enabled=_as_bool(data.get("x_id_enrichment_enabled", True)),
        post_changes_worker_enabled=post_changes_worker_enabled,
        post_changes_worker_interval_seconds=_validated_optional_int(
            data, "post_changes_worker_interval_seconds"
        ),
        scrape_user_posts=_as_bool(data.get("scrape_user_posts", True)),
        scrape_hashtag_posts=_as_bool(data.get("scrape_hashtag_posts", True)),
        scrape_user_reposts=_as_bool(data.get("scrape_user_reposts", True)),
        user_reposts_max_tweets=_validated_int(data, "user_reposts_max_tweets", 30),
        max_comments_per_post=_validated_int(data, "max_comments_per_post", 500),
        max_post_checks_per_cycle=_validated_int(data, "max_post_checks_per_cycle", 20),
        change_check_first_days=_validated_int(data, "change_check_first_days", 1),
        change_check_early_days=_validated_int(data, "change_check_early_days", 7),
        change_check_late_days=_validated_int(data, "change_check_late_days", 30),
        parallel_tabs=max(1, min(5, _validated_int(data, "parallel_tabs", 1))),
        taxonomy_version=(str(data["taxonomy_version"]).strip() if data.get("taxonomy_version") else None),
        profile_all_clustered_users=_as_bool(data.get("profile_all_clustered_users", True)),
        profile_discovery_min_daily_posts=max(
            1, _validated_int(data, "profile_discovery_min_daily_posts", 3)
        ),
        db=DatabaseConfig(
            enabled=db_enabled,
            url=db_data.get("url"),
            table_suffix=str(db_data.get("table_suffix", "live") or "live"),
        ),
    )


def _default_config_path() -> Optional[Path]:
    """
    Returns the default config path if either YAML or JSON exists.
    """

    yaml_path = Path("config/config.yaml")
    json_path = Path("config/config.json")
    if yaml_path.exists():
        return yaml_path
    if json_path.exists():
        return json_path
    return None


def _load_from_env() -> Dict[str, Any]:
    """
    Fallback that builds configuration from environment variables.
    """

    env_users = os.getenv("SCRAPER_USERS", "")
    env_hashtags = os.getenv("SCRAPER_HASHTAGS", "")
    env_profile_users = os.getenv("SCRAPER_PROFILE_USERS", "")
    return {
        "users": [u for u in env_users.split(",") if u],
        "hashtags": [h for h in env_hashtags.split(",") if h],
        "profile_users": [u for u in env_profile_users.split(",") if u],
        "output_dir": os.getenv("SCRAPER_OUTPUT_DIR", "data"),
        "chrome_debug_address": os.getenv("SCRAPER_DEBUG_ADDRESS", "127.0.0.1:9222"),
        "max_tweets_per_query": os.getenv("SCRAPER_MAX_TWEETS", "50"),
        "hashtag_batch_size": os.getenv("SCRAPER_HASHTAG_BATCH_SIZE", "3"),
        "monitor_interval_seconds": os.getenv("SCRAPER_MONITOR_INTERVAL_SECONDS", "60"),
        "hashtags_worker_enabled": os.getenv("SCRAPER_HASHTAGS_WORKER_ENABLED", "true"),
        "hashtags_worker_interval_seconds": os.getenv("SCRAPER_HASHTAGS_WORKER_INTERVAL_SECONDS"),
        "users_worker_enabled": os.getenv("SCRAPER_USERS_WORKER_ENABLED", "true"),
        "users_worker_interval_seconds": os.getenv("SCRAPER_USERS_WORKER_INTERVAL_SECONDS"),
        "x_id_enrichment_enabled": os.getenv("SCRAPER_X_ID_ENRICHMENT_ENABLED", "true"),
        "post_changes_worker_enabled": os.getenv("SCRAPER_POST_CHANGES_WORKER_ENABLED"),
        "post_changes_worker_interval_seconds": os.getenv("SCRAPER_POST_CHANGES_WORKER_INTERVAL_SECONDS"),
        "scrape_user_posts": os.getenv("SCRAPER_USER_POSTS", "true"),
        "scrape_hashtag_posts": os.getenv("SCRAPER_HASHTAG_POSTS", "true"),
        "max_comments_per_post": os.getenv("SCRAPER_MAX_COMMENTS_PER_POST", "500"),
        "max_post_checks_per_cycle": os.getenv("SCRAPER_MAX_POST_CHECKS_PER_CYCLE", "20"),
        "change_check_first_days": os.getenv("SCRAPER_CHANGE_CHECK_FIRST_DAYS", "1"),
        "change_check_early_days": os.getenv("SCRAPER_CHANGE_CHECK_EARLY_DAYS", "7"),
        "change_check_late_days": os.getenv("SCRAPER_CHANGE_CHECK_LATE_DAYS", "30"),
        "parallel_tabs": os.getenv("SCRAPER_PARALLEL_TABS", "1"),
        "profile_discovery_min_daily_posts": os.getenv(
            "SCRAPER_PROFILE_DISCOVERY_MIN_DAILY_POSTS", "3"
        ),
        "db": {
            "enabled": os.getenv("SCRAPER_DB_ENABLED", "false"),
            "url": os.getenv("SCRAPER_DB_URL", None),
            "table_suffix": os.getenv("SCRAPER_DB_TABLE_SUFFIX", "live"),
        },
    }


def _as_bool(value: Any, default: bool = False) -> bool:
    """
    Converts a string/bool to a boolean flag.
    """

    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y", "on"}
    return bool(value)
