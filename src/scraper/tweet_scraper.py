"""
Module for scraping tweets using Selenium WebDriver.

Classes:
- SearchScrapper: Handles scraping of Twitter search queries.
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
from .models import ScrapeOutcome, Tweet

_JS_EXTRACT_TWEETS = """
return Array.from(document.querySelectorAll('article[data-testid="tweet"]')).map(article => {
    // Detect the "social context" banner (e.g. "Alice reposted", "Pinned",
    // "Alice and 2 others reposted"). The element is sometimes a <span>,
    // sometimes a <div>, and the localized text varies — match on either
    // "repost" or the legacy "retweet" wording, case-insensitive.
    const socialCtx = article.querySelector('[data-testid="socialContext"]');
    const ctxText = socialCtx && socialCtx.textContent ? socialCtx.textContent.toLowerCase() : '';
    const isRetweet = !!ctxText && (ctxText.includes('repost') || ctxText.includes('retweet'));
    let retweetedBy = null;
    if (isRetweet) {
        // The banner usually wraps a profile link to the reposter. Search the
        // banner itself first, then walk up to the closest container.
        const scopes = [socialCtx, socialCtx.closest('a'), socialCtx.parentElement, socialCtx.closest('div')];
        for (const scope of scopes) {
            if (!scope) continue;
            const links = scope.tagName === 'A' ? [scope] : Array.from(scope.querySelectorAll('a[href]'));
            for (const link of links) {
                const href = link.getAttribute('href') || '';
                // Profile URLs look like "/handle" — skip /i/, /home, /search, /status, etc.
                const m = href.match(/^\\/([A-Za-z0-9_]{1,15})(?:\\/?$|\\?)/);
                if (m && !['i', 'home', 'search', 'explore', 'notifications', 'messages', 'compose'].includes(m[1].toLowerCase())) {
                    retweetedBy = m[1];
                    break;
                }
            }
            if (retweetedBy) break;
        }
    }

    // Find ALL status links — pick the one belonging to the actual tweet, not a quoted embed
    const allLinks = Array.from(article.querySelectorAll('a[href*="/status/"]'));
    // Quote tweets sit inside a nested div; the main tweet's link is outside any quote container
    const quoteContainer = article.querySelector('[data-testid="quoteTweet"]') ||
                           article.querySelector('div[role="link"][tabindex="0"]');
    let statusLink = null;
    for (const link of allLinks) {
        if (quoteContainer && quoteContainer.contains(link)) continue;
        statusLink = link;
        break;
    }
    if (!statusLink && allLinks.length > 0) statusLink = allLinks[0];
    const url = statusLink ? statusLink.href : null;
    const tweetId = url ? url.split('/status/').pop().split(/[?/]/).shift() : null;

    let author = null;
    // Get the first @handle from the User-Name div (skipping quoted tweet handles)
    const userNameDivs = article.querySelectorAll('div[data-testid="User-Name"]');
    const mainUserDiv = userNameDivs.length > 0 ? userNameDivs[0] : null;
    if (mainUserDiv) {
        for (const span of mainUserDiv.querySelectorAll('span')) {
            const t = span.textContent;
            if (t && t.startsWith('@')) { author = t.substring(1); break; }
        }
    }

    // Get tweet text — skip text inside quote tweet containers
    let content = null;
    let tweetLang = null;
    const allTextEls = article.querySelectorAll('div[data-testid="tweetText"]');
    for (const el of allTextEls) {
        if (quoteContainer && quoteContainer.contains(el)) continue;
        content = el.innerText;
        tweetLang = el.getAttribute('lang') || el.closest('[lang]')?.getAttribute('lang') || null;
        break;
    }

    // Detect if tweet has been auto-translated by Grok/X
    let isTranslated = false;
    const articleText = article.innerText || '';
    if (articleText.includes('Translated by') || articleText.includes('Show original') ||
        articleText.includes('Translated from')) {
        isTranslated = true;
    }

    const nameEl = mainUserDiv ? mainUserDiv.querySelector('span') : null;
    const fullName = nameEl ? nameEl.innerText : null;

    const timeEl = article.querySelector('time');
    const timestamp = timeEl ? timeEl.getAttribute('datetime') : null;

    const retweet = article.querySelector('button[data-testid="retweet"]');
    const like = article.querySelector('button[data-testid="like"]');
    const reply = article.querySelector('button[data-testid="reply"]');
    const bookmark = article.querySelector('button[data-testid="bookmark"]');
    const groupEl = article.querySelector('[role="group"]');
    const viewsRaw = groupEl ? groupEl.innerText : null;
    const views = viewsRaw ? viewsRaw.split('\\n').pop() : null;

    const imgEl = article.querySelector('div[data-testid="tweetPhoto"] img');
    const imageUrl = imgEl ? imgEl.src : null;

    const videoEl = article.querySelector('div[data-testid="videoPlayer"] video');
    const videoUrl = videoEl ? videoEl.src : null;
    const videoPoster = videoEl ? videoEl.poster : null;

    let replyTo = null;
    for (const span of article.querySelectorAll('span')) {
        if (span.textContent && span.textContent.includes('Replying to')) {
            const container = span.closest('div');
            if (container) {
                for (const h of container.querySelectorAll('span')) {
                    if (h.textContent && h.textContent.startsWith('@')) {
                        replyTo = h.textContent.substring(1);
                        break;
                    }
                }
            }
            break;
        }
    }

    return {
        id: tweetId, url: url, author: author, fullName: fullName,
        content: content, timestamp: timestamp,
        retweets: retweet ? retweet.innerText : null,
        likes: like ? like.innerText : null,
        comments: reply ? reply.innerText : null,
        bookmarks: bookmark ? bookmark.innerText : null,
        views: views, imageUrl: imageUrl, videoUrl: videoUrl,
        videoPoster: videoPoster, replyTo: replyTo,
        isRetweet: !!isRetweet, retweetedBy: retweetedBy,
        lang: tweetLang, isTranslated: isTranslated
    };
});
"""

_JS_EXTRACT_COMMENTS = """
return Array.from(document.querySelectorAll('article[data-testid="tweet"]')).map(article => {
    const statusLink = article.querySelector('a[href*="/status/"]');
    const url = statusLink ? statusLink.href : null;
    const commentId = url ? url.split('/').pop() : null;

    let author = null;
    for (const span of article.querySelectorAll('div[data-testid="User-Name"] span')) {
        const t = span.textContent;
        if (t && t.startsWith('@')) { author = t.substring(1); break; }
    }

    let type = 'reply';
    const quoteContainer = article.querySelector('[data-testid="quoteTweet"]') ||
                           article.querySelector('div[role="link"][tabindex="0"]');
    if (quoteContainer) {
        type = 'quote_tweet';
    }

    // Get comment text — skip text inside quote tweet containers (same logic as main extractor)
    let content = null;
    const allTextEls = article.querySelectorAll('div[data-testid="tweetText"]');
    for (const el of allTextEls) {
        if (quoteContainer && quoteContainer.contains(el)) continue;
        content = el.innerText;
        break;
    }

    const timeEl = article.querySelector('time');
    const timestamp = timeEl ? timeEl.getAttribute('datetime') : null;

    return { id: commentId, author: author, text: content, timestamp: timestamp, url: url, type: type };
});
"""


class SearchScrapper:
    """
    Scraper for Twitter (X) search queries.

    Methods:
    - scrape_twitter_query(query_url, hashtag, max_tweets): Scrapes tweets based on a search query URL.
    """
    _THROTTLE_COOLDOWNS = (60, 120, 300)  # escalating cooldown durations

    def __init__(self, driver: webdriver.Chrome, logger: logging.Logger | None = None):
        """
        Initializes the SearchScrapper with a Selenium WebDriver instance.

        Parameters:
        - driver (webdriver.Chrome): The Selenium WebDriver instance.
        """
        self.driver = driver
        self.logger = logger or logging.getLogger(__name__)
        self._consecutive_throttles = 0
        # Populated by every public scrape_* method so main.py can react
        # to RATE_LIMITED / DOM_CHANGED / LOGIN_REQUIRED without breaking
        # the existing return-type contract (set[Tweet] etc).
        self._last_outcome: ScrapeOutcome = ScrapeOutcome.UNKNOWN

    @property
    def last_outcome(self) -> ScrapeOutcome:
        return self._last_outcome

    def _classify_page(self, exc: BaseException | None = None) -> ScrapeOutcome:
        """Classify the current page state. Never raises."""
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

    def _recover_from_throttle(self) -> bool:
        """
        Recover from X.com rate-limit throttle by waiting on about:blank.

        Uses escalating cooldowns: 60s → 120s → 300s for consecutive throttles.
        Resets after a successful scrape.
        """
        idx = min(self._consecutive_throttles, len(self._THROTTLE_COOLDOWNS) - 1)
        wait_secs = self._THROTTLE_COOLDOWNS[idx]
        self._consecutive_throttles += 1
        self.driver.get("about:blank")
        self.logger.warning(
            "X.com throttle detected — cooling off for %ds on about:blank (escalation level %d)...",
            wait_secs, self._consecutive_throttles,
        )
        sleep(wait_secs)
        self.logger.info(
            "Throttle cooldown complete (%ds). Retrying original request.", wait_secs
        )
        return True

    def scrape_twitter_query(
        self,
        query_url: str,
        hashtag: str,
        max_tweets: int,
        stop_date: str | None = None,
        *,
        skip_navigation: bool = False,
    ):
        """
        Scrapes tweets from a given Twitter search query.

        Parameters:
        - query_url (str): URL for the Twitter search query.
        - hashtag (str): Associated hashtag for the search query.
        - max_tweets (int): Maximum number of tweets to scrape.
        - stop_date (str|None): ISO date; stop scrolling if a tweet is older than this.
        - skip_navigation (bool): Parse the page already open in the current tab.

        Returns:
        - set[Tweet]: A set of Tweet objects containing scraped data.
        """
        self._last_outcome = ScrapeOutcome.UNKNOWN
        max_retries = 1 if skip_navigation else 2
        for attempt in range(1, max_retries + 1):
            if not skip_navigation:
                try:
                    self.driver.get(query_url)
                except Exception as exc:
                    # Driver may have died between pace() and get() — propagate
                    # as DRIVER_CRASH so main.py triggers recovery.
                    self._last_outcome = classify_failure(None, exc=exc)
                    raise

            try:
                WebDriverWait(self.driver, 15).until(
                    lambda d: (
                        d.find_elements(By.XPATH, '//article[@data-testid="tweet"]')
                        or self._check_no_results()
                    )
                )
                if self._check_no_results():
                    self.logger.info("No results found for: %s", hashtag)
                    self._last_outcome = ScrapeOutcome.NO_NEW_CONTENT
                    return set()
                break  # tweets found, proceed to scraping
            except TimeoutException as exc:
                self._last_outcome = self._classify_page(exc=exc)
                if self._last_outcome is ScrapeOutcome.RATE_LIMITED:
                    self.logger.warning(
                        "Throttled on attempt %d/%d for: %s",
                        attempt, max_retries, hashtag,
                    )
                    if attempt < max_retries and self._recover_from_throttle():
                        continue
                    self.logger.warning("Giving up on %s after %d throttled attempts", hashtag, attempt)
                    self._last_outcome = ScrapeOutcome.RATE_LIMITED
                    return set()

                self.logger.info("Timeout: No tweets found for: %s", hashtag)
                return set()
        else:
            self._last_outcome = ScrapeOutcome.RATE_LIMITED
            return set()

        self._consecutive_throttles = 0
        self.logger.info("Scraping...")
        hashtag_tweets = set()
        processed_ids = set()
        prev_height = self.driver.execute_script('return document.body.scrollHeight')
        stale_scrolls = 0

        while len(hashtag_tweets) < max_tweets:
            try:
                raw_tweets = self.driver.execute_script(_JS_EXTRACT_TWEETS)

                for raw in raw_tweets:
                    if len(hashtag_tweets) >= max_tweets:
                        break

                    tweet_id = raw.get("id")
                    if not tweet_id or tweet_id in processed_ids:
                        continue

                    author = raw.get("author")
                    if not author:
                        continue

                    if raw.get("isTranslated"):
                        self.logger.debug(
                            "Tweet %s by @%s appears auto-translated (lang=%s) — capturing as-is",
                            tweet_id, author, raw.get("lang"),
                        )

                    content = raw.get("content")
                    timestamp = raw.get("timestamp") or "No timestamp available"

                    if stop_date and timestamp and timestamp != "No timestamp available":
                        try:
                            if timestamp[:10] < stop_date:
                                return hashtag_tweets
                        except (TypeError, IndexError):
                            pass

                    url = raw.get("url")
                    reply_to = raw.get("replyTo")
                    hashtags_found = tuple(re.findall(r'#\w+', content)) if content else tuple()

                    new_tweet = Tweet(
                        ID=tweet_id, author=author,
                        fullName=raw.get("fullName"),
                        content=content, timestamp=timestamp,
                        retweets=raw.get("retweets"),
                        likes=raw.get("likes"),
                        hashtag=hashtag,
                        views=raw.get("views"),
                        comments=raw.get("comments"),
                        bookmarks=raw.get("bookmarks"),
                        image_url=raw.get("imageUrl"),
                        video_url=raw.get("videoUrl"),
                        video_preview_image_url=raw.get("videoPoster"),
                        hashtags=hashtags_found,
                        url=url,
                        is_reply=reply_to is not None,
                        in_reply_to=reply_to,
                        is_retweet=bool(raw.get("isRetweet")),
                        retweeted_by=raw.get("retweetedBy"),
                    )
                    hashtag_tweets.add(new_tweet)
                    processed_ids.add(tweet_id)

                self.driver.execute_script('window.scrollBy(0, 1000)')
                try:
                    WebDriverWait(self.driver, 2).until(
                        lambda d: d.execute_script('return document.body.scrollHeight') > prev_height
                    )
                except TimeoutException:
                    pass

                curr_height = self.driver.execute_script('return document.body.scrollHeight')
                if curr_height == prev_height:
                    stale_scrolls += 1
                    if stale_scrolls >= 5:
                        break
                else:
                    stale_scrolls = 0
                prev_height = curr_height

            except StaleElementReferenceException:
                pass
            except Exception as exc:
                self.logger.debug("Error during tweet extraction: %s", exc)
                break

        self.logger.info('Scraping complete.')
        self._last_outcome = (
            ScrapeOutcome.SUCCESS if hashtag_tweets else ScrapeOutcome.NO_NEW_CONTENT
        )
        return hashtag_tweets

    def scrape_tweet_page(self, tweet_url: str, max_comments: int = 500, *, skip_navigation: bool = False):
        """
        Scrapes a tweet page for current text, deletion status, and replies.

        When *skip_navigation* is True the caller has already triggered
        navigation to the tweet URL (e.g. via TabPool.dispatch).
        """
        self._last_outcome = ScrapeOutcome.UNKNOWN
        status = re.search(r"/status/(\d+)(?=[/?#]|$)", tweet_url)
        if status is None:
            return {"deleted": False, "text": None, "comments": []}
        tweet_id = status[1]
        if not skip_navigation:
            self.driver.get(tweet_url)

        for attempt in range(2):
            try:
                main_tweet = WebDriverWait(self.driver, 15).until(
                    lambda _driver: self._find_main_tweet(tweet_id)
                )
                break
            except TimeoutException as exc:
                # A reply can render an unavailable parent before the requested reply.
                notice = self._post_notice(tweet_id)
                if notice == "deleted":
                    self._consecutive_throttles = 0
                    self._last_outcome = ScrapeOutcome.SUCCESS
                    return {"deleted": True, "text": None, "comments": []}
                if notice == "unavailable":
                    self._consecutive_throttles = 0
                    self._last_outcome = ScrapeOutcome.POST_UNAVAILABLE
                    return {"deleted": False, "text": None, "comments": []}
                self._last_outcome = self._classify_page(exc=exc)
                if (
                    attempt != 0
                    or self._last_outcome is not ScrapeOutcome.RATE_LIMITED
                    or not self._recover_from_throttle()
                ):
                    return {"deleted": False, "text": None, "comments": []}
                self.driver.get(tweet_url)

        self._consecutive_throttles = 0
        main_text = None
        for _attempt in range(3):
            if main_tweet is None:
                break
            try:
                self._click_show_original(main_tweet)
                main_text = main_tweet.find_element(By.XPATH, './/div[@data-testid="tweetText"]').text
                break
            except NoSuchElementException:
                main_text = None
                break
            except StaleElementReferenceException:
                sleep(0.5)
                main_tweet = self._find_main_tweet(tweet_id)
        else:
            main_tweet = None

        if main_tweet is None:
            self._last_outcome = self._classify_page()
            return {"deleted": False, "text": None, "comments": []}

        comments = self._scrape_replies(max_comments=max_comments, main_tweet=main_tweet) if max_comments > 0 else []
        self._last_outcome = ScrapeOutcome.SUCCESS
        return {"deleted": False, "text": main_text, "comments": comments}

    def _check_no_results(self) -> bool:
        try:
            col = self.driver.find_element(
                By.XPATH, '//div[@data-testid="primaryColumn"]'
            )
            text = col.text.lower()
            return any(marker in text for marker in (
                "no results",
                "hasn't posted",
                "hasn\u2019t posted",
                "posts will show up here",
            ))
        except (NoSuchElementException, StaleElementReferenceException):
            return False

    @staticmethod
    def _safe_text(root, xpath: str):
        """
        Returns the text of a nested element or None if it's missing.
        """
        try:
            return root.find_element(By.XPATH, xpath).text
        except NoSuchElementException:
            return None

    @staticmethod
    def _extract_reply_to(tweet):
        """
        Returns the replied-to username when the tweet is a reply.
        """
        try:
            reply_label = tweet.find_element(By.XPATH, './/span[contains(text(), "Replying to")]')
            container = reply_label.find_element(By.XPATH, "./ancestor::div[1]")
            handles = container.find_elements(By.XPATH, './/span[starts-with(text(), "@")]')
            if handles:
                return handles[0].text.replace("@", "")
            return None
        except NoSuchElementException:
            return None

    def _post_notice(self, tweet_id: str) -> str | None:
        return self.driver.execute_script(r"""
            const statusId = location.pathname.match(/\/status\/(\d+)(?:\/|$)/)?.[1];
            if (statusId !== arguments[0]) return null;
            const column = document.querySelector('[data-testid="primaryColumn"]');
            if (!column) return null;
            let notice = null;
            for (const element of column.querySelectorAll('div, span')) {
                if (element.closest('article') || element.querySelector('article') ||
                    !element.getClientRects().length) continue;
                const text = element.innerText.trim();
                if (/^this (post|tweet) (was|has been) deleted\b/i.test(text)) return 'deleted';
                if (/^(this (post|tweet) is unavailable|(this )?(post|tweet) (was )?not found)\b/i.test(text)) {
                    notice = 'unavailable';
                }
            }
            return notice;
        """, tweet_id)

    def _click_show_original(self, tweet_element) -> None:
        """If the tweet is auto-translated, click 'Show original' to get the real text."""
        try:
            show_original = tweet_element.find_elements(
                By.XPATH,
                './/*[contains(text(), "Show original") or contains(text(), "show original")]'
            )
            if show_original:
                show_original[0].click()
                sleep(0.5)
                return
            translated_by = tweet_element.find_elements(
                By.XPATH,
                './/*[contains(text(), "Translated by") or contains(text(), "Translated from")]'
            )
            if translated_by:
                for el in translated_by:
                    sibling_links = el.find_elements(By.XPATH, './following-sibling::*[contains(text(), "Show original")]')
                    if sibling_links:
                        sibling_links[0].click()
                        sleep(0.5)
                        return
                    parent = el.find_element(By.XPATH, '..')
                    parent_links = parent.find_elements(By.XPATH, './/*[contains(text(), "Show original")]')
                    if parent_links:
                        parent_links[0].click()
                        sleep(0.5)
                        return
        except Exception:
            pass

    def _find_main_tweet(self, tweet_id: str):
        return self.driver.execute_script(r"""
            const statusId = path => path.match(/\/status\/(\d+)(?:\/|$)/)?.[1];
            if (statusId(location.pathname) !== arguments[0]) return null;
            for (const article of document.querySelectorAll(
                '[data-testid="primaryColumn"] article[data-testid="tweet"]'
            )) {
                if (!article.getClientRects().length || article.parentElement.closest('article')) continue;
                const link = article.querySelector('a[href*="/status/"] time')?.closest('a');
                const quote = link?.closest('[data-testid="quoteTweet"], div[role="link"][tabindex="0"]');
                if (link && !(quote && article.contains(quote)) &&
                    statusId(link.pathname) === arguments[0]) return article;
            }
            return null;
        """, tweet_id)

    def _scrape_replies(self, max_comments: int, main_tweet):
        comments = []
        seen_ids = set()

        main_tweet_id = None
        if main_tweet is not None:
            try:
                link = main_tweet.find_element(By.XPATH, './/a[contains(@href, "/status/")]')
                main_tweet_id = link.get_attribute('href').split('/')[-1]
            except (NoSuchElementException, AttributeError):
                pass

        prev_height = self.driver.execute_script('return document.body.scrollHeight')
        no_new_attempts = 0

        while len(comments) < max_comments:
            try:
                raw_comments = self.driver.execute_script(_JS_EXTRACT_COMMENTS)

                for raw in raw_comments:
                    comment_id = raw.get("id")
                    if comment_id and comment_id == main_tweet_id:
                        continue
                    if comment_id and comment_id in seen_ids:
                        continue
                    if not (raw.get("author") or raw.get("text") or raw.get("timestamp")):
                        continue
                    if comment_id:
                        seen_ids.add(comment_id)
                    comments.append(raw)
                    if len(comments) >= max_comments:
                        break

                self.driver.execute_script('window.scrollBy(0, 1200)')
                try:
                    WebDriverWait(self.driver, 1.5).until(
                        lambda d: d.execute_script('return document.body.scrollHeight') > prev_height
                    )
                except TimeoutException:
                    pass

                curr_height = self.driver.execute_script('return document.body.scrollHeight')
                if curr_height == prev_height:
                    no_new_attempts += 1
                    if no_new_attempts >= 5:
                        break
                else:
                    no_new_attempts = 0
                prev_height = curr_height
            except StaleElementReferenceException:
                pass

        return comments
