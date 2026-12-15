"""
Module for scraping user profile metadata on Twitter (X) using Selenium WebDriver.
"""

import logging

from selenium import webdriver
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.common.by import By
from selenium.common.exceptions import StaleElementReferenceException, NoSuchElementException, TimeoutException
from time import sleep
import random
import re

from .failure_classifier import classify_failure
from .models import ScrapeOutcome, UserProfile


class UserProfileScraper:
    """
    Scraper for user profile details.
    """

    def __init__(self, driver: webdriver.Chrome, logger: logging.Logger | None = None):
        self.driver = driver
        self.logger = logger or logging.getLogger(__name__)
        # Populated by scrape_profile() so main.py can react to
        # RATE_LIMITED / LOGIN_REQUIRED / DOM_CHANGED without changing
        # the existing `UserProfile | None` return contract.
        self._last_outcome: ScrapeOutcome = ScrapeOutcome.UNKNOWN
        self._dead_accounts: set[str] = set()

    @property
    def last_outcome(self) -> ScrapeOutcome:
        return self._last_outcome

    def _classify_page(self, exc: BaseException | None = None) -> ScrapeOutcome:
        """Classify the current page. Never raises."""
        try:
            body = self.driver.page_source
        except Exception:
            body = None
        try:
            url = self.driver.current_url
        except Exception:
            url = None
        empty = False
        body_text = ""
        try:
            body_text = self.driver.find_element(By.TAG_NAME, "body").text
            empty = len(body_text) < 50
        except Exception:
            pass
        return classify_failure(body, exc=exc, empty_body=empty, url=url, visible_text=body_text)

    def scrape_profile(self, username: str, *, skip_navigation: bool = False) -> UserProfile | None:
        """
        Scrapes a user's profile page for metadata.

        When *skip_navigation* is True the caller has already triggered
        navigation to the profile page (e.g. via TabPool.dispatch), so
        the blocking driver.get() and staleness check are skipped.
        """
        self._last_outcome = ScrapeOutcome.UNKNOWN

        if username.lower() in self._dead_accounts:
            self.logger.debug("Skipping known dead account @%s", username)
            self._last_outcome = ScrapeOutcome.NO_NEW_CONTENT
            return None

        if not skip_navigation:
            old_username_el = None
            try:
                old_username_el = self.driver.find_element(
                    By.XPATH, '//div[@data-testid="UserName"]'
                )
            except NoSuchElementException:
                pass

            self.driver.get(f"https://x.com/{username}")

            if old_username_el is not None:
                try:
                    WebDriverWait(self.driver, 10).until(EC.staleness_of(old_username_el))
                except TimeoutException as exc:
                    self.logger.warning(
                        "Old DOM element did not become stale for @%s — skipping to avoid data leak",
                        username,
                    )
                    self._last_outcome = self._classify_page(exc=exc)
                    return None

        sleep(1.5)

        error_xpaths = [
            '//*[contains(text(), "This account doesn")]',
            '//*[contains(text(), "Account suspended")]',
            '//*[contains(text(), "doesn\u2019t exist")]',
        ]
        for xp in error_xpaths:
            try:
                self.driver.find_element(By.XPATH, xp)
                self._dead_accounts.add(username.lower())
                if len(self._dead_accounts) % 50 == 0:
                    self.logger.info(
                        "Dead accounts so far: %d (latest: @%s)",
                        len(self._dead_accounts), username,
                    )
                else:
                    self.logger.debug(
                        "Error/empty page detected for @%s — added to dead accounts", username,
                    )
                self._last_outcome = ScrapeOutcome.NO_NEW_CONTENT
                return None
            except NoSuchElementException:
                continue

        try:
            WebDriverWait(self.driver, 15).until(
                EC.presence_of_element_located((By.XPATH, '//div[@data-testid="UserName"]'))
            )
        except TimeoutException as exc:
            self._last_outcome = self._classify_page(exc=exc)
            return None

        expected_path = f"/{username}".lower()
        url_ok = False
        for _ in range(5):
            current = self.driver.current_url.split("?")[0].split("#")[0].lower()
            if current.endswith(expected_path) or current.endswith(expected_path + "/"):
                url_ok = True
                break
            sleep(1)
        if not url_ok:
            self.logger.warning(
                "URL mismatch for @%s: expected path %s, got %s — skipping",
                username, expected_path, self.driver.current_url,
            )
            # Typical cause: login redirect. Let classify_page decide.
            self._last_outcome = self._classify_page()
            return None

        displayed_handle = self._safe_text(
            '//div[@data-testid="UserName"]//span[starts-with(text(), "@")]'
        )
        if not displayed_handle:
            self.logger.warning(
                "Could not find @handle in DOM for @%s — skipping to avoid stale data",
                username,
            )
            self._last_outcome = ScrapeOutcome.DOM_CHANGED
            return None
        clean = displayed_handle.lstrip("@").strip()
        if clean.lower() != username.lower():
            self.logger.warning(
                "DOM username mismatch for @%s: page shows @%s — skipping",
                username, clean,
            )
            # Not DOM drift and not a login prompt — the driver loaded a
            # different user. Treat as NO_NEW_CONTENT so we don't waste a
            # retry budget on a healthy-but-wrong redirect.
            self._last_outcome = ScrapeOutcome.NO_NEW_CONTENT
            return None

        full_name = self._safe_text('//div[@data-testid="UserName"]//span')
        bio = self._extract_bio()
        location = self._safe_text('//span[@data-testid="UserLocation"]')
        website = self._safe_attr('//a[@data-testid="UserUrl"]', "href")

        # X renders the followers stat as a link ending in either
        # "/followers" or "/verified_followers" (common on notable/verified
        # accounts). Match both, and avoid the "/following" link by anchoring
        # on the href tail so a substring match can't pick the wrong stat.
        followers = self._extract_count_any(
            [
                '//a[substring(@href, string-length(@href) - 9) = "/followers"]',
                '//a[contains(@href, "/verified_followers")]',
                '//a[contains(@href, "/followers")]',
                '//span[contains(text(), "Followers")]/ancestor::a[1]',
            ]
        )
        following = self._extract_count_any(
            [
                '//a[substring(@href, string-length(@href) - 9) = "/following"]',
                '//a[contains(@href, "/following")]',
                '//span[contains(text(), "Following")]/ancestor::a[1]',
            ]
        )

        verified = bool(
            self.driver.find_elements(
                By.XPATH,
                '//div[@data-testid="UserName"]//*[name()="svg" and (contains(@data-testid,"icon-verified") or contains(@aria-label,"Verified"))]'
                ' | //div[@data-testid="UserName"]//*[contains(@aria-label,"Verified")]',
            )
        )

        try:
            WebDriverWait(self.driver, 10).until(
                EC.presence_of_element_located(
                    (By.XPATH, '//div[@data-testid="UserAvatar-Container"]//img')
                )
            )
        except TimeoutException:
            pass

        profile_image_url = self._safe_attr(
            '//div[@data-testid="UserAvatar-Container"]//img[@src]',
            "src",
        )
        if profile_image_url:
            profile_image_url = re.sub(
                r"_(bigger|normal|mini|reasonably_small|\d+x\d+)\.",
                "_400x400.",
                profile_image_url,
            )

        banner_url = self._safe_attr('//img[contains(@src, "/profile_banners/")]', "src")
        if not banner_url:
            banner_url = self._safe_attr('//a[contains(@href, "/header_photo")]//img', "src")
        if not banner_url:
            try:
                el = self.driver.find_element(
                    By.XPATH,
                    '//a[contains(@href, "/header_photo")]//div[contains(@style, "background-image")]',
                )
                style = el.get_attribute("style") or ""
                m = re.search(r'url\("?([^")\s]+)"?\)', style)
                if m:
                    banner_url = m.group(1)
            except NoSuchElementException:
                pass
        total_posts = self._extract_posts_count()

        account_created_at = self._extract_join_date()

        self._last_outcome = ScrapeOutcome.SUCCESS
        return UserProfile(
            username=username,
            full_name=full_name,
            bio=bio,
            followers=followers,
            following=following,
            location=location,
            website=website,
            verified=verified,
            profile_image_url=profile_image_url,
            banner_url=banner_url,
            total_posts=total_posts,
            account_created_at=account_created_at,
            # username_changes_count / last_username_change require opening the
            # "About this account" modal (see _scrape_about_account), which
            # needs extra clicks per profile and risks rate-limiting the 24/7
            # scraper. They are intentionally left None on the lightweight path;
            # the derived username_changes_* features are therefore unavailable
            # by design (the extractor self-disables on None). See
            # paper/methodology/feature-audit.md (Phase 7).
            username_changes_count=None,
            last_username_change=None,
        )

    def _safe_text(self, xpath: str) -> str | None:
        try:
            return self.driver.find_element(By.XPATH, xpath).text
        except NoSuchElementException:
            return None

    def _safe_attr(self, xpath: str, attr: str) -> str | None:
        try:
            return self.driver.find_element(By.XPATH, xpath).get_attribute(attr)
        except NoSuchElementException:
            return None

    def _extract_bio(self) -> str | None:
        return self._safe_text(
            '//div[@data-testid="UserDescription"]'
        ) or self._safe_attr(
            '//meta[@name="description"] | //meta[@property="og:description"]',
            "content",
        )

    def _extract_join_date(self) -> str | None:
        """Extract the join date directly from the profile page ('Joined Month Year' span)."""
        try:
            join_el = self.driver.find_element(
                By.XPATH,
                '//span[@data-testid="UserJoinDate"] | '
                '//span[contains(text(), "Joined ")]'
            )
            text = join_el.text or ""
            m = re.search(r'Joined\s+(.+)', text)
            if m:
                return m.group(1).strip()
        except NoSuchElementException:
            pass
        return None

    def _extract_count_any(self, xpaths: list[str]) -> str | None:
        for xpath in xpaths:
            try:
                element = self.driver.find_element(By.XPATH, xpath)
            except NoSuchElementException:
                continue
            count = self._extract_count_from_element(element)
            if count:
                return count
        return None

    def _extract_count_from_element(self, element) -> str | None:
        candidates = []
        text = element.text or ""
        if text:
            candidates.append(text)
        aria_label = element.get_attribute("aria-label") or ""
        if aria_label:
            candidates.append(aria_label)
        title = element.get_attribute("title") or ""
        if title:
            candidates.append(title)
        for candidate in candidates:
            match = re.search(r"([\d,.]+[KkMm]?)", candidate)
            if match:
                return match.group(1)
        spans = element.find_elements(By.XPATH, ".//span")
        for span in spans:
            candidate = span.text or ""
            if not candidate:
                candidate = span.get_attribute("aria-label") or ""
            match = re.search(r"([\d,.]+[KkMm]?)", candidate)
            if match:
                return match.group(1)
        return None

    def _scrape_about_account(self, username: str) -> dict:
        """
        Opens the '...' menu on a profile and clicks 'About this account'
        to extract creation date and username change info.
        Returns a dict with keys: account_created_at, username_changes_count, last_username_change.
        """
        result: dict = {}

        # Strategy 1: Try the direct "About this account" link (newer X profiles)
        try:
            about_link = self.driver.find_element(
                By.XPATH,
                '//a[contains(@href, "/account")]'
                '[.//span[contains(translate(text(),"ABOUT","about"),"about")]]',
            )
            about_link.click()
            sleep(random.uniform(1.0, 2.0))
            result = self._parse_about_modal(username)
            if result:
                self._close_modal_or_back(username)
                return result
        except (NoSuchElementException, TimeoutException):
            pass

        # Strategy 2: "..." menu → "About this account"
        try:
            actions_btn = WebDriverWait(self.driver, 5).until(
                EC.element_to_be_clickable((By.XPATH, '//button[@data-testid="userActions"]'))
            )
            actions_btn.click()
            sleep(random.uniform(0.5, 1.0))

            menu_items = WebDriverWait(self.driver, 5).until(
                EC.presence_of_all_elements_located((By.XPATH, '//div[@role="menuitem"]'))
            )
            about_item = None
            for item in menu_items:
                text = (item.text or "").lower()
                if "about" in text:
                    about_item = item
                    break
            if not about_item:
                self.logger.warning("No 'About' menu item found for @%s", username)
                self.driver.find_element(By.TAG_NAME, "body").click()
                sleep(0.3)
                return result

            about_item.click()
            sleep(random.uniform(1.0, 2.0))

            result = self._parse_about_modal(username)
            self._close_modal_or_back(username)

        except (TimeoutException, NoSuchElementException, StaleElementReferenceException) as exc:
            self.logger.warning("Could not scrape 'About this account' for @%s: %s", username, exc)
            try:
                self.driver.find_element(By.TAG_NAME, "body").click()
                sleep(0.3)
            except Exception:
                pass
        return result

    def _parse_about_modal(self, username: str) -> dict:
        """Parse the About this account modal/page and return extracted data."""
        result: dict = {}
        modal_texts: list[str] = []
        try:
            modal = WebDriverWait(self.driver, 5).until(
                EC.presence_of_element_located((
                    By.XPATH,
                    '//div[@aria-modal="true"]'
                    ' | //div[@role="dialog"]'
                    ' | //div[@data-testid="sheetDialog"]',
                ))
            )
            spans = modal.find_elements(By.XPATH, ".//span")
            modal_texts = [s.text for s in spans if s.text and s.text.strip()]
        except TimeoutException:
            self.logger.warning("About modal did not appear for @%s", username)
            return result

        for text in modal_texts:
            lower = text.lower()
            if "joined" in lower:
                result["account_created_at"] = (
                    text.replace("Joined ", "").replace("joined ", "").strip()
                )
            if "username change" in lower:
                match = re.search(r"(\d+)\s+username\s+change", lower)
                if match:
                    result["username_changes_count"] = int(match.group(1))
            if "last on" in lower:
                result["last_username_change"] = (
                    text.replace("Last on ", "").replace("last on ", "").strip()
                )

        if "account_created_at" in result and "username_changes_count" not in result:
            result["username_changes_count"] = 0

        if not result:
            self.logger.warning(
                "About modal opened but no data parsed for @%s (texts: %s)",
                username,
                modal_texts[:10],
            )
        return result

    def _close_modal_or_back(self, username: str) -> None:
        """Close the about modal if open, or press back."""
        try:
            close_btn = self.driver.find_element(
                By.XPATH,
                '//div[@aria-modal="true"]//button[@aria-label="Close"]'
                ' | //div[@role="dialog"]//button[@aria-label="Close"]'
                ' | //button[@data-testid="app-bar-close"]',
            )
            close_btn.click()
        except NoSuchElementException:
            try:
                self.driver.find_element(By.TAG_NAME, "body").click()
            except Exception:
                pass
        sleep(0.5)

    # Matches "1,234 posts", "5.2K posts", "10M Tweets", "3,456 Tweets".
    _POSTS_COUNT_RE = re.compile(
        r"([\d][\d,.\u00a0\u202f ]*[KkMm]?)\s*(?:posts|tweets)\b",
        re.IGNORECASE,
    )

    def _extract_posts_count(self) -> str | None:
        """Extract the profile post count.

        X renders the post count as a subtitle under the display name in the
        primary-column header (e.g. "1,234 posts"), NOT as text inside the
        timeline tab. The old tab-based heuristic therefore matched nothing
        (total_posts was 100% NULL in the DB). We try, in order:

        1. The header subtitle next to ``UserName`` ("N posts").
        2. Any element in the primary column whose text is "<count> posts".
        3. The document-title fallback ("Name (@handle) / X" sometimes omits
           it, so this is best-effort only).
        4. The legacy tab heuristic, kept as a last resort.

        Returns the raw count string (e.g. "1,234", "5.2K"); the DB writer's
        ``_to_int`` normalizes K/M and thousands separators.
        """
        # Strategy 1: header subtitle. On the profile header the post count
        # renders as a div like "74K posts" under the display name. The number
        # and the word "posts" are usually in separate descendant spans, so we
        # match on the element's *aggregated* text (.text) in Python rather
        # than an XPath text() predicate (which only sees direct text nodes and
        # silently misses the nested-span case). We restrict the search to the
        # primary column so timeline-tweet "N posts" strings can't leak in, and
        # require the matched text to be short (header subtitle, not a tweet).
        header_xpaths = [
            '//div[@data-testid="primaryColumn"]//h2/following-sibling::div//div',
            '//div[@data-testid="primaryColumn"]//div',
        ]
        for xpath in header_xpaths:
            try:
                elements = self.driver.find_elements(By.XPATH, xpath)
            except (NoSuchElementException, StaleElementReferenceException):
                elements = []
            for el in elements:
                try:
                    txt = (el.text or "").strip()
                except StaleElementReferenceException:
                    continue
                # Header subtitle is short ("74K posts"); skip long tweet bodies
                # that merely end in the word "posts".
                if not txt or len(txt) > 24 or "\n" in txt:
                    continue
                count = self._parse_posts_count_text(el)
                if count:
                    return count
            # First xpath is the precise header location; if it found nothing,
            # fall through to the broader primary-column scan.

        # Strategy 2: the timeline tab (legacy). Modern X labels the tab just
        # "Posts" with no count, but older layouts and some locales include it.
        try:
            tabs = self.driver.find_elements(By.XPATH, '//a[@role="tab"] | //div[@role="tab"]')
        except NoSuchElementException:
            tabs = []
        for tab in tabs:
            label = (tab.text or "").lower()
            aria = (tab.get_attribute("aria-label") or "").lower()
            combined = label + " " + aria
            if "post" in combined or "tweet" in combined:
                count = self._parse_posts_count_text(tab)
                if count:
                    return count
        return None

    def _parse_posts_count_text(self, element) -> str | None:
        """Pull the "<count> posts/tweets" number out of an element.

        Looks at the element's own text and aria-label, then its descendant
        spans, and requires the number to be adjacent to the word
        "posts"/"tweets" so we never mistake a follower/following count for
        the post count.
        """
        candidates: list[str] = []
        try:
            if element.text:
                candidates.append(element.text)
        except StaleElementReferenceException:
            return None
        aria = element.get_attribute("aria-label") or ""
        if aria:
            candidates.append(aria)
        for candidate in candidates:
            m = self._POSTS_COUNT_RE.search(candidate)
            if m:
                cleaned = m.group(1).replace("\u00a0", "").replace("\u202f", "").strip()
                if cleaned:
                    return cleaned
        return None
