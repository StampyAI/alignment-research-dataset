import logging
from datetime import datetime
from dataclasses import dataclass, field
from urllib.parse import urljoin
from typing import List, Dict, Any
import re

import pytz
import requests
import feedparser
from bs4 import BeautifulSoup
from bs4.element import ResultSet, Tag
from markdownify import markdownify

from align_data.db.models import Article
from align_data.common.alignment_dataset import AlignmentDataset
from align_data.common.retry import with_retry
from align_data.settings import REQUEST_TIMEOUT

logger = logging.getLogger(__name__)


class InvalidFeedError(Exception):
    """The feed URL answered, but not with a usable feed.

    `is_feed` tells a broken feed (an RSS or Atom document that could not be parsed)
    from a page that is no feed at all.
    """

    def __init__(self, message: str, is_feed: bool = False):
        super().__init__(message)
        self.is_feed = is_feed


def _parse_error(feed: feedparser.FeedParserDict) -> Exception | None:
    """The reason feedparser could not parse the feed properly, if there is one.

    `bozo` is also set for two things that are not parse errors: a Content-Type that
    is missing or not an XML one (many servers send feeds as text/html), and a
    declared charset that turned out wrong and was replaced by the one that worked.
    """
    if not feed.get("bozo"):
        return None
    error = feed.get("bozo_exception")
    if isinstance(error, (feedparser.NonXMLContentType, feedparser.CharacterEncodingOverride)):
        return None
    return error or Exception("malformed feed")


@with_retry(exceptions=(requests.exceptions.Timeout, requests.exceptions.ConnectionError))
def fetch_page(url: str, **kwargs) -> requests.Response:
    """GET `url` with the standard timeout, retrying transient network errors.

    The one place the blog fetchers go through for a page, an index or a feed, so
    that none of them can hang forever and a blip does not cost a post or a blog.
    The status is not checked: what a 404 means is for the caller to say.
    """
    return requests.get(url, allow_redirects=True, timeout=REQUEST_TIMEOUT, **kwargs)


def fetch_feed(url: str) -> feedparser.FeedParserDict:
    """Fetch and parse the RSS/Atom feed at `url`.

    Fetches through requests rather than letting feedparser fetch the URL itself:
    feedparser uses urllib with no timeout, so a stalled server hangs the run
    forever, and it returns an empty feed on a 404 without raising, so a broken
    feed URL goes unnoticed. Here a bad status raises (it won't self-resolve), and
    so does a response that is not a usable feed (InvalidFeedError); transient
    network errors are retried, per the CLAUDE.md retry policy.
    """
    # Keep the User-Agent feedparser itself would send: some sources answer the
    # python-requests default with a 403.
    resp = fetch_page(url, headers={"User-Agent": feedparser.USER_AGENT})
    resp.raise_for_status()
    # feedparser no longer fetches the feed, so tell it what it would have known: where
    # the feed was served from (the base for relative links) and its Content-Type (which
    # may be the only place the charset is declared).
    response_headers = {"content-location": resp.url}
    if content_type := resp.headers.get("content-type"):
        response_headers["content-type"] = content_type
    feed = feedparser.parse(resp.content, response_headers=response_headers)
    # A parked domain or an error page can answer 200. feedparser doesn't raise on
    # those: it returns no entries, with `bozo` set or no feed format recognised.
    # A real feed with no posts (recognised format, no parse error) is fine, and so
    # is a malformed feed that still yields entries.
    if not feed.get("entries") and (_parse_error(feed) or not feed.get("version")):
        reason = _parse_error(feed) or "not an RSS or Atom document"
        raise InvalidFeedError(
            f"{url} did not return a usable feed: {reason}", is_feed=bool(feed.get("version"))
        )
    return feed


@dataclass
class HTMLDataset(AlignmentDataset):
    """
    Fetches articles from a different blog by collecting links to articles from an index page.
    """

    url: str
    done_key = "url"

    authors: List[str] = field(default_factory=list)

    item_selector = "article"
    title_selector = "article h1"
    text_selector = "article"
    source_type = "blog"
    ignored_selectors = []

    # One post that cannot be fetched says nothing about the other posts of the blog.
    skipped_item_errors = (requests.exceptions.RequestException,)

    def extract_authors(self, article):
        return self.authors

    def get_item_key(self, item: Tag) -> str:
        first_href = item.find("a")["href"]
        href_base, *_ = first_href.split("?")
        return urljoin(self.url, href_base)

    @property
    def items_list(self) -> ResultSet[Tag]:
        logger.info(f"Fetching entries from {self.url}")
        response = fetch_page(self.url)
        soup = BeautifulSoup(response.content, "html.parser")
        articles = soup.select(self.item_selector)
        logger.info(f"Found {len(articles)} articles")
        return articles

    def _extra_values(self, contents: BeautifulSoup):
        return {}

    def get_contents(self, article_url: str) -> Dict[str, Any]:
        contents = self.fetch_contents(article_url)

        title = self._get_title(contents)
        date_published = self._get_published_date(contents)

        return {
            "text": self._get_text(contents),
            "url": article_url,
            "title": title,
            "source": self.name,
            "source_type": "blog",
            "date_published": date_published,
            "authors": self.extract_authors(contents),
            **self._extra_values(contents),
        }

    def process_entry(self, article: Tag) -> Article:
        article_url = self.get_item_key(article)
        contents = self.get_contents(article_url)
        if not contents.get("text"):
            return None

        return self.make_data_entry(contents)

    def fetch_contents(self, url: str):
        logger.info(f"Fetching {url}")
        resp = fetch_page(url)
        return BeautifulSoup(resp.content, "html.parser")

    def _get_title(self, contents):
        title = contents.select_one(self.title_selector)
        return title and title.extract().text.strip()

    def _get_text(self, contents):
        article = contents.select_one(self.text_selector)
        if not article:
            return None

        self._strip_ignored(article)
        return self._extract_markdown(article)

    def _strip_ignored(self, element):
        """Remove everything matching `ignored_selectors` from the given element."""
        for selector in self.ignored_selectors:
            for elem in element.select(selector):
                elem.extract()

    def _find_date(self, items):
        for i in items:
            if re.match(r"\w+ \d{1,2}, \d{4}", i.text):
                return datetime.strptime(i.text, "%b %d, %Y").replace(tzinfo=pytz.UTC)

    def _extract_markdown(self, element):
        return element and markdownify(str(element)).strip()


@dataclass
class RSSDataset(HTMLDataset):
    date_format = "%a, %d %b %Y %H:%M:%S %z"

    def get_item_key(self, item: str) -> str:
        return item

    @property
    def feed_url(self):
        return f"{self.url}/rss.xml"

    def extract_authors(self, item):
        if "authors" in item:
            return [a["name"] for a in item["authors"] if a.get("name")]
        return self.authors

    @staticmethod
    def _get_title(item):
        return item["title"]

    def _get_published_date(self, item):
        date_published = item.get("published") or item.get("pubDate")
        return super()._get_published_date(date_published)

    def _get_text(self, item):
        soup = self._content_soup(item)
        if not soup:
            return None

        self._strip_ignored(soup)
        return self._extract_markdown(soup)

    @staticmethod
    def _content_soup(item):
        """Parse the post body that the feed carries, if there is one."""
        html = item.get("content") and item["content"][0].get("value")
        return BeautifulSoup(html, "html.parser") if html else None

    def fetch_contents(self, url: str):
        item = self.items[url]
        if "content" in item:
            return item

        logger.info("Fetching {}".format(url))
        resp = fetch_page(url)
        soup = BeautifulSoup(resp.content, "html.parser")
        return dict(
            self.items[url],
            soup=soup,
        )

    def _extract_item_url(self, item) -> str | None:
        return item.get("link")

    @property
    def items_list(self):
        logger.info(f"Fetching entries from {self.feed_url}")
        feed = fetch_feed(self.feed_url)
        self.items = {
            url: item
            for item in feed["entries"]
            if (url := self._extract_item_url(item))
        }
        return list(self.items.keys())
