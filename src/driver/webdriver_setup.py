"""
Module for setting up Selenium WebDriver for scraping Twitter (X).

Functions:
- setup_web_driver(): Configures and initializes a Selenium WebDriver instance.
"""

import json
import logging
import math
import os
import time
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlsplit

from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.chrome.service import Service


logger = logging.getLogger(__name__)
NAVIGATION_INTERVAL_SECONDS = 14


class NavigationPacer:
    def __init__(self):
        self.last_navigation_at = None
        self.blocked_until = 0.0
        self.backoff_seconds = 60

    def observe(self, response):
        url = urlsplit(response.get("url", ""))
        if url.hostname not in {"x.com", "api.x.com", "twitter.com"}:
            return
        if response.get("status") != 429:
            return
        headers = {key.lower(): value for key, value in response.get("headers", {}).items()}
        delays = []
        for name in ("x-rate-limit-reset", "retry-after"):
            value = headers.get(name)
            if value is None:
                continue
            try:
                delay = float(value)
                if name == "x-rate-limit-reset":
                    delay -= time.time()
            except (ValueError, TypeError):
                if name != "retry-after":
                    continue
                try:
                    delay = parsedate_to_datetime(value).timestamp() - time.time()
                except (ValueError, TypeError, OverflowError):
                    continue
            if math.isfinite(delay) and delay > 0:
                delays.append(delay + 1)
        now = time.monotonic()
        delay = max(delays) if delays else (
            self.blocked_until - now if now < self.blocked_until else self.backoff_seconds
        )
        if now >= self.blocked_until:
            self.backoff_seconds = min(3600, self.backoff_seconds * 2)
        self.blocked_until = max(self.blocked_until, now + delay)
        logger.warning("X HTTP 429 on %s; navigation paused for at least %.0fs", url.path, delay)


# Keep the account's cooldown when WebDriver reconnects or Chrome restarts.
_navigation_pacer = NavigationPacer()


class ScraperChrome(webdriver.Chrome):
    def pace_navigation(self):
        while True:
            for entry in self.get_log("performance"):
                try:
                    message = json.loads(entry["message"])["message"]
                except (KeyError, TypeError, ValueError):
                    continue
                if message.get("method") == "Network.responseReceived":
                    _navigation_pacer.observe(message["params"]["response"])
            now = time.monotonic()
            gap = (
                0 if _navigation_pacer.last_navigation_at is None
                else _navigation_pacer.last_navigation_at + NAVIGATION_INTERVAL_SECONDS - now
            )
            delay = max(gap, _navigation_pacer.blocked_until - now)
            if delay <= 0:
                _navigation_pacer.last_navigation_at = now
                return
            time.sleep(min(delay, 60))

    def get(self, url):
        if urlsplit(url).hostname in {"x.com", "api.x.com", "twitter.com"}:
            self.pace_navigation()
        return super().get(url)


def setup_web_driver(debug_address: str = "127.0.0.1:9222"):
    """
    Sets up and initializes a Selenium WebDriver instance for Chrome.

    This version attaches Selenium to an already-running Chrome instance
    that you start manually with remote debugging enabled. That Chrome
    window uses your normal profile and login state.

    Flow:
    1. Start Chrome manually with a debug port, e.g. on macOS:

       /Applications/Google\\ Chrome.app/Contents/MacOS/Google\\ Chrome \
           --remote-debugging-port=9222 \
           --user-data-dir=\"$HOME/chrome-selenium-profile\"

    2. Log in to X in that Chrome window.
    3. Run `python main.py` – Selenium will attach to that window and
       start navigating/searching without creating a new profile.

    Args:
        debug_address: host:port of the Chrome instance started with remote debugging.

    Returns:
    - webdriver.Chrome: A Selenium WebDriver instance with Chrome configuration.
    """
    chrome_options = Options()
    chrome_options.add_experimental_option("debuggerAddress", debug_address)
    chrome_options.set_capability("goog:loggingPrefs", {"performance": "ALL"})
    chrome_options.add_experimental_option("perfLoggingPrefs", {"enableNetwork": True, "enablePage": False})

    driver_name = "chromedriver.exe" if os.name == "nt" else "chromedriver"
    cached_drivers = list((Path.home() / ".cache" / "selenium" / "chromedriver").rglob(driver_name))
    service = Service(str(max(cached_drivers, key=lambda path: path.stat().st_mtime))) if cached_drivers else None
    driver = ScraperChrome(service=service, options=chrome_options)
    driver.set_page_load_timeout(30)
    driver.implicitly_wait(0)

    return driver
