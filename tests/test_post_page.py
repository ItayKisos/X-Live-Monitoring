from unittest.mock import Mock, patch

import pytest
from selenium.common.exceptions import TimeoutException

from src.scraper.models import ScrapeOutcome
from src.scraper.tweet_scraper import SearchScrapper


@pytest.mark.parametrize(
    ("notice", "deleted", "outcome"),
    [
        ("deleted", True, ScrapeOutcome.SUCCESS),
        ("unavailable", False, ScrapeOutcome.POST_UNAVAILABLE),
        (None, False, ScrapeOutcome.DOM_CHANGED),
    ],
)
def test_post_notice_is_checked_after_the_page_has_rendered(notice, deleted, outcome):
    scraper = SearchScrapper(Mock())
    with (
        patch.object(scraper, "_find_main_tweet", return_value=None) as find_post,
        patch.object(scraper, "_post_notice", return_value=notice) as find_notice,
        patch.object(scraper, "_classify_page", return_value=ScrapeOutcome.DOM_CHANGED),
        patch("src.scraper.tweet_scraper.WebDriverWait") as wait,
    ):
        def wait_for_post(condition):
            find_notice.assert_not_called()
            assert condition(scraper.driver) is None
            raise TimeoutException()

        wait.return_value.until.side_effect = wait_for_post
        assert scraper.scrape_tweet_page("https://x.com/test/status/123?ref=example")["deleted"] is deleted

    find_post.assert_called_once_with("123")
    find_notice.assert_called_once_with("123")
    assert scraper.last_outcome is outcome


def test_live_post_takes_priority_over_other_notices():
    scraper = SearchScrapper(Mock())
    main_post = Mock()
    main_post.find_element.return_value.text = "Live post"
    with (
        patch.object(scraper, "_find_main_tweet", return_value=main_post),
        patch.object(scraper, "_post_notice") as find_notice,
        patch.object(scraper, "_click_show_original"),
    ):
        result = scraper.scrape_tweet_page("https://x.com/test/status/123", max_comments=0)

    assert result == {"deleted": False, "text": "Live post", "comments": []}
    assert scraper.last_outcome is ScrapeOutcome.SUCCESS
    find_notice.assert_not_called()
