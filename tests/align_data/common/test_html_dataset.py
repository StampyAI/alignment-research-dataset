import logging
from unittest.mock import patch, Mock

import feedparser
import pytest
import requests
from requests.structures import CaseInsensitiveDict
from bs4 import BeautifulSoup
from dateutil.parser import parse

from align_data import settings
from align_data.common.html_dataset import HTMLDataset, InvalidFeedError, RSSDataset, fetch_feed


@pytest.fixture
def html_dataset():
    dataset = HTMLDataset(
        name="bla", url="http://example.com", authors=["John Smith", "Your momma"]
    )

    return dataset


SAMPLE_CONTENTS = """
  <div>

    bla bla bla <a href="http://ble.com">a link</a> bla bla


  </div>
"""
SAMPLE_HTML = f"""
<article>
  <h1>
       This is the title
  </h1>
  {SAMPLE_CONTENTS}
</article>
"""


def test_html_dataset_extract_authors(html_dataset: HTMLDataset):
    assert html_dataset.extract_authors("dummy variable") == [
        "John Smith",
        "Your momma",
    ]


def test_html_dataset_get_title(html_dataset: HTMLDataset):
    item = f"""
    <article>
      <h1>   This is the title
      </h1>
      <a href="{html_dataset.url}/path/to/article">click to read more</a>
    </article>
    """
    soup = BeautifulSoup(item, "html.parser")
    assert html_dataset._get_title(soup) == "This is the title"


def test_html_dataset_get_title_missing(html_dataset):
    soup = BeautifulSoup("", "html.parser")
    assert html_dataset._get_title(soup) is None


def test_html_dataset_get_item_key(html_dataset):
    item = f"""
    <div>
      <h2>the title</h2>
      <a href="{html_dataset.url}/path/to/article">click to read more</a>
    </div>
    """
    soup = BeautifulSoup(item, "html.parser")
    assert html_dataset.get_item_key(soup) == "http://example.com/path/to/article"


def test_html_dataset_items_list(html_dataset):
    text = """
    <div>
      <article>article 1</article>
      <article>article 2</article>
      <article>article 3</article>
      <article>article 4</article>
      <article>article 5</article>
    </div>
    """
    with patch("requests.get", return_value=Mock(content=text)):
        assert [i.text for i in html_dataset.items_list] == [
            "article 1",
            "article 2",
            "article 3",
            "article 4",
            "article 5",
        ]


def test_html_datasetfetch_contents(html_dataset):
    with patch("requests.get", return_value=Mock(content=SAMPLE_HTML)):
        assert html_dataset.fetch_contents("url") == BeautifulSoup(SAMPLE_HTML, "html.parser")


def test_html_dataset_get_text(html_dataset):
    soup = BeautifulSoup(f"<article>{SAMPLE_CONTENTS}</article>", "html.parser")
    assert html_dataset._get_text(soup) == "bla bla bla [a link](http://ble.com) bla bla"


def test_html_dataset_find_date(html_dataset):
    text = """
    <div>
        <span>Some random thing</span>
        <span>another random thing</span>
        <span>Oct 7, 2023</span>
        <span>more random stuff</span>
        </div>
    </div>
    """
    soup = BeautifulSoup(text, "html.parser")
    assert html_dataset._find_date(soup.select("span")) == parse("2023-10-07T00:00:00Z")


@pytest.mark.parametrize(
    "text",
    (
        SAMPLE_CONTENTS,
        BeautifulSoup(SAMPLE_CONTENTS, "html.parser"),
    ),
)
def test_html_dataset_extract_metadata(html_dataset, text):
    assert html_dataset._extract_markdown(text) == "bla bla bla [a link](http://ble.com) bla bla"


def test_html_dataset_process_entry(html_dataset):
    item = f"""
    <div>
      <h2>the title</h2>
      <a href="{html_dataset.url}/path/to/article">click to read more</a>
    </div>
    """
    article = BeautifulSoup(item, "html.parser")

    with patch("requests.get", return_value=Mock(content=SAMPLE_HTML)):
        assert html_dataset.process_entry(article).to_dict() == {
            "authors": ["John Smith", "Your momma"],
            "date_published": None,
            "id": None,
            "source": "bla",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla [a link](http://ble.com) bla bla",
            "title": "This is the title",
            "url": "http://example.com/path/to/article",
        }


def test_html_dataset_process_entry_no_text(html_dataset):
    item = f'<div><a href="{html_dataset.url}/path/to/article">click to read more</a></div>'
    article = BeautifulSoup(item, "html.parser")

    with patch("requests.get", return_value=Mock(content="")):
        assert html_dataset.process_entry(article) is None


def test_html_dataset_newline_in_title(html_dataset: HTMLDataset):
    html_with_newline_title = f"""
    <article>
        <h1>
            the title\nwith a newline
        </h1>
            <div>
                bla bla bla <a href="{html_dataset.url}/path/to/article">click to read more</a> bla bla
            </div>
    </article>
    """
    article = BeautifulSoup(html_with_newline_title, "html.parser")

    with patch("requests.get", return_value=Mock(content=html_with_newline_title)):
        assert html_dataset.process_entry(article).to_dict() == {
            "authors": ["John Smith", "Your momma"],
            "date_published": None,
            "id": None,
            "source": "bla",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla [click to read more](http://example.com/path/to/article) bla bla",
            "title": "the title with a newline",
            "url": "http://example.com/path/to/article",
        }


@pytest.mark.parametrize(
    "item, authors",
    (
        ({}, ["default author"]),
        ({"bla": 123123}, ["default author"]),
        ({"authors": []}, []),
        ({"authors": [{}, {"bla": "asd"}, {"name": None}, {"name": ""}]}, []),
        (
            {"authors": [{"name": "John Smith"}, {"name": "your momma"}]},
            ["John Smith", "your momma"],
        ),
    ),
)
def test_rss_dataset_extract_authors(item, authors):
    dataset = RSSDataset(name="bla", url="http://example.org", authors=["default author"])
    assert dataset.extract_authors(item) == authors


def test_rss_dataset_get_title():
    assert RSSDataset._get_title({"title": "title"}) == "title"


@pytest.mark.parametrize(
    "item, date",
    (
        ({"published": "2012/01/02 12:32"}, parse("2012-01-02T12:32:00Z")),
        ({"pubDate": "2012/01/02 12:32"}, parse("2012-01-02T12:32:00Z")),
        (
            {
                "pubDate": "2032/01/02 12:32",
                "published": "2012/01/02 12:32",
            },
            parse("2012-01-02T12:32:00Z"),
        ),
        ({"bla": "bla"}, None),
    ),
)
def test_rss_dataset_get_published_date(item, date):
    dataset = RSSDataset(name="bla", url="http://example.org", authors=["default author"])
    assert dataset._get_published_date(item) == date


@pytest.mark.parametrize(
    "item",
    (
        {},
        {"content": None},
        {"content": ""},
        {"content": []},
        {"content": [{}]},
        {"content": [{"bla": "asd"}]},
    ),
)
def test_rss_dataset_get_text_missing(item):
    dataset = RSSDataset(name="bla", url="http://example.org")
    assert not dataset._get_text(item)


def test_rss_dataset_get_text():
    dataset = RSSDataset(name="bla", url="http://example.org")
    assert (
        dataset._get_text({"content": [{"value": SAMPLE_CONTENTS}]})
        == "bla bla bla [a link](http://ble.com) bla bla"
    )


def test_rss_dataset_get_text_ignored_selectors():
    """Feed content honors ignored_selectors, the same way page content does in HTMLDataset."""
    dataset = RSSDataset(name="bla", url="http://example.org")
    dataset.ignored_selectors = ["footer", "div.subscribe"]
    html = (
        "<p>keep this</p>"
        '<div class="subscribe">Subscribe now</div>'
        "<p>and this</p>"
        "<footer>Share this post</footer>"
    )
    assert dataset._get_text({"content": [{"value": html}]}) == "keep this\n\nand this"


def test_rss_dataset_get_text_does_not_change_the_item():
    dataset = RSSDataset(name="bla", url="http://example.org")
    dataset.ignored_selectors = ["footer"]
    html = "<p>keep this</p><footer>Share this post</footer>"
    item = {"content": [{"value": html}]}
    dataset._get_text(item)
    assert item == {"content": [{"value": html}]}


def test_rss_datasetfetch_contents_with_contents():
    dataset = RSSDataset(name="bla", url="http://example.org")
    dataset.items = {"http://bla.bla": {"content": "contents"}}

    assert dataset.fetch_contents("http://bla.bla") == {"content": "contents"}


def test_rss_datasetfetch_contents_no_contents():
    dataset = RSSDataset(name="bla", url="http://example.org")
    dataset.items = {"http://bla.bla": {}}

    contents = "<div>bla</div>"
    with patch("requests.get", return_value=Mock(content=contents)):
        assert dataset.fetch_contents("http://bla.bla") == {
            "soup": BeautifulSoup(contents, "html.parser")
        }


def test_rss_dataset_items_list():
    dataset = RSSDataset(name="bla", url="http://example.org")
    contents = {
        "entries": [
            {
                "link": f"http://example.org/article-{i}",
                "title": f"Article no {i}",
            }
            for i in range(5)
        ]
    }

    with patch("requests.get", return_value=_resp()), patch(
        "feedparser.parse", return_value=contents
    ):
        assert dataset.items_list == [f"http://example.org/article-{i}" for i in range(5)]


# --- Network timeouts and loud feed failures (#254) ---------------------------
#
# `feedparser.parse(url)` fetches through urllib with no timeout, and returns an
# empty feed on a 404 without raising. These pin the fixed behaviour: feeds are
# fetched with requests (with a timeout) and the body handed to feedparser, a bad
# status is loud, transient errors are retried per the CLAUDE.md policy, and every
# other requests.get carries a timeout. Hosts use `.invalid` so that nothing here
# can reach the network even while the implementation is missing.

SAMPLE_FEED = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Example feed</title>
    <link>http://feed.invalid</link>
    <item>
      <title>Article no 0</title>
      <link>http://feed.invalid/article-0</link>
    </item>
    <item>
      <title>Article no 1</title>
      <link>http://feed.invalid/article-1</link>
    </item>
  </channel>
</rss>
"""
SAMPLE_FEED_LINKS = ["http://feed.invalid/article-0", "http://feed.invalid/article-1"]


def _resp(content=b"", status=200, url="http://feed.invalid/rss.xml", content_type=None):
    """A fake `requests.Response` whose `raise_for_status` raises on 4xx/5xx like the real one.

    `url` is the final URL after redirects, as on a real response; `content_type` is the
    Content-Type header, left out of the headers when None.
    """
    headers = CaseInsensitiveDict({"Content-Type": content_type} if content_type else {})
    resp = Mock(content=content, status_code=status, url=url, headers=headers)
    if status >= 400:
        resp.raise_for_status.side_effect = requests.exceptions.HTTPError(
            f"{status} error", response=resp
        )
    return resp


def test_rss_dataset_items_list_fetches_feed_with_timeout():
    """The feed is fetched via requests with a timeout and the body handed to feedparser,
    rather than feedparser fetching the URL itself (urllib, no timeout -- can hang forever)."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch("requests.get", return_value=_resp(SAMPLE_FEED)) as mock_get:
        assert dataset.items_list == SAMPLE_FEED_LINKS

    mock_get.assert_called_once()
    assert mock_get.call_args.args[0] == "http://feed.invalid/rss.xml"
    assert mock_get.call_args.kwargs["timeout"] == settings.REQUEST_TIMEOUT


@patch("align_data.common.retry.time.sleep")
def test_rss_dataset_items_list_raises_on_http_error(mock_sleep):
    """A 404 feed is loud rather than silently empty, and is not retried (it won't self-resolve)."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch("requests.get", return_value=_resp(status=404)) as mock_get:
        with pytest.raises(requests.exceptions.HTTPError):
            dataset.items_list
    assert mock_get.call_count == 1


@patch("align_data.common.retry.time.sleep")
def test_rss_dataset_items_list_retries_transient_errors(mock_sleep):
    """Connection resets and read timeouts are retried, per the CLAUDE.md retry policy."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch(
        "requests.get",
        side_effect=[
            requests.exceptions.ConnectionError("connection reset"),
            requests.exceptions.ReadTimeout("read timed out"),
            _resp(SAMPLE_FEED),
        ],
    ) as mock_get:
        assert dataset.items_list == SAMPLE_FEED_LINKS
    assert mock_get.call_count == 3


@patch("align_data.common.retry.time.sleep")
def test_rss_dataset_items_list_raises_after_persistent_timeout(mock_sleep):
    """If the host stays unreachable the last error propagates instead of the run hanging."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch(
        "requests.get", side_effect=requests.exceptions.ReadTimeout("read timed out")
    ) as mock_get:
        with pytest.raises(requests.exceptions.RequestException):
            dataset.items_list
    assert mock_get.call_count == 3


def test_html_dataset_items_list_passes_timeout(html_dataset):
    with patch("requests.get", return_value=Mock(content="<article></article>")) as mock_get:
        html_dataset.items_list
    assert mock_get.call_args.kwargs["timeout"] == settings.REQUEST_TIMEOUT


def test_html_dataset_fetch_contents_passes_timeout(html_dataset):
    with patch("requests.get", return_value=Mock(content=SAMPLE_HTML)) as mock_get:
        html_dataset.fetch_contents("http://example.com/article")
    assert mock_get.call_args.kwargs["timeout"] == settings.REQUEST_TIMEOUT


def test_rss_dataset_fetch_contents_passes_timeout():
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    dataset.items = {"http://bla.bla": {}}
    with patch("requests.get", return_value=Mock(content="<div>bla</div>")) as mock_get:
        dataset.fetch_contents("http://bla.bla")
    assert mock_get.call_args.kwargs["timeout"] == settings.REQUEST_TIMEOUT


# --- Feeds that answer 200 but are not usable feeds (#254) ---------------------
#
# A dead or moved source does not always fail with an HTTP error: a parked domain,
# a maintenance page or an empty body all come back as 200. feedparser does not
# raise on those, it returns no entries (usually with `bozo` set), so the source
# would quietly ingest nothing. These pin that such a response is loud, while a
# real feed that just has no posts, or a slightly malformed feed that still has
# posts, keeps working.

PARKING_PAGE = b"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>feed.invalid is parked</title>
<link rel="stylesheet" href="park.css"></head>
<body><p>This domain is parked<br>Buy it & more</p><img src=logo.png></body></html>
"""
EMPTY_RSS_FEED = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Example feed</title><link>http://feed.invalid</link></channel></rss>
"""
EMPTY_ATOM_FEED = b"""<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"><title>Example feed</title></feed>
"""
# cut off in the middle of the third item: feedparser sets `bozo` but still returns two entries
TRUNCATED_FEED = SAMPLE_FEED[: SAMPLE_FEED.rindex(b"</item>")] + b"</item><item><title>Article no 2</ti"
# broken XML (bare `&`) and no posts
MALFORMED_EMPTY_FEED = EMPTY_RSS_FEED.replace(b"Example feed", b"Example & feed")


@pytest.mark.parametrize(
    "body",
    (
        PARKING_PAGE,
        b"",
        b"Service temporarily unavailable",
        b'{"error": "not found"}',
        # well-formed XML that is not a feed: feedparser does not even set `bozo` here
        b'<?xml version="1.0"?><html xmlns="http://www.w3.org/1999/xhtml"><body><p>hi</p></body></html>',
        MALFORMED_EMPTY_FEED,
    ),
    ids=("parking-page", "empty-body", "plain-text", "json", "xhtml", "malformed-empty-feed"),
)
@patch("align_data.common.retry.time.sleep")
def test_rss_dataset_items_list_raises_when_response_is_not_a_feed(mock_sleep, body):
    """A 200 that is not a usable feed is loud rather than an empty blog, and is not retried."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch("requests.get", return_value=_resp(body)) as mock_get:
        with pytest.raises(InvalidFeedError, match="http://feed.invalid/rss.xml"):
            dataset.items_list
    assert mock_get.call_count == 1


@pytest.mark.parametrize("body", (EMPTY_RSS_FEED, EMPTY_ATOM_FEED), ids=("rss", "atom"))
def test_rss_dataset_items_list_accepts_valid_feed_without_posts(body):
    """A real feed with no posts (e.g. a brand new blog) is not an error."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch("requests.get", return_value=_resp(body)):
        assert dataset.items_list == []


def test_rss_dataset_items_list_accepts_malformed_feed_with_posts():
    """`bozo` alone is not an error: many live feeds are slightly malformed but usable."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch("requests.get", return_value=_resp(TRUNCATED_FEED)):
        assert dataset.items_list == SAMPLE_FEED_LINKS


def test_fetch_feed_identifies_itself_as_feedparser():
    """Feeds used to be fetched by feedparser itself, under feedparser's User-Agent. Some
    sources answer the default python-requests User-Agent with a 403 instead (checked live
    2026-11-13: aiimpacts.org on every page, intelligence.org and yudkowsky.net past the last
    page), so the fetch keeps identifying itself the way it always has."""
    with patch("requests.get", return_value=_resp(SAMPLE_FEED)) as mock_get:
        fetch_feed("http://feed.invalid/rss.xml")
    assert mock_get.call_args.kwargs["headers"]["User-Agent"] == feedparser.USER_AGENT


# --- The feed's own URL and Content-Type reach feedparser (review of #263) -----
#
# When feedparser fetched the feed itself it knew the feed's URL and its HTTP
# headers. Handed only the body, it cannot resolve relative links (which then fail
# as article URLs) and it has to guess a charset that is only declared in the
# Content-Type header.

RELATIVE_LINKS_FEED = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Example feed</title>
    <link>/</link>
    <item><title>Article no 0</title><link>/posts/article-0</link></item>
    <item><title>Article no 1</title><link>article-1</link></item>
  </channel>
</rss>
"""


def test_fetch_feed_resolves_relative_links_against_the_feed_url():
    with patch("requests.get", return_value=_resp(RELATIVE_LINKS_FEED)):
        feed = fetch_feed("http://feed.invalid/rss.xml")
    assert [entry["link"] for entry in feed["entries"]] == [
        "http://feed.invalid/posts/article-0",
        "http://feed.invalid/article-1",
    ]


def test_fetch_feed_resolves_relative_links_against_the_url_after_redirects():
    """The base is where the feed was actually served from, not the URL that was asked for."""
    resp = _resp(RELATIVE_LINKS_FEED, url="https://www.feed.invalid/blog/rss.xml")
    with patch("requests.get", return_value=resp):
        feed = fetch_feed("http://feed.invalid/rss.xml")
    assert [entry["link"] for entry in feed["entries"]] == [
        "https://www.feed.invalid/posts/article-0",
        "https://www.feed.invalid/blog/article-1",
    ]


def test_rss_dataset_items_list_has_absolute_urls_for_relative_links():
    """These are the URLs `fetch_contents` requests, so a relative one fails the blog."""
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    with patch("requests.get", return_value=_resp(RELATIVE_LINKS_FEED)):
        assert dataset.items_list == [
            "http://feed.invalid/posts/article-0",
            "http://feed.invalid/article-1",
        ]


def _feed_titled(title: str, encoding: str) -> bytes:
    """A one-post feed in `encoding` that does not declare its encoding in the XML."""
    return (
        '<?xml version="1.0"?><rss version="2.0"><channel><title>Example feed</title>'
        f"<item><title>{title}</title><link>http://feed.invalid/a</link></item>"
        "</channel></rss>"
    ).encode(encoding)


@pytest.mark.parametrize(
    "title, encoding",
    (("Привет", "windows-1251"), ("Łódź", "iso-8859-2"), ("日本語", "shift_jis")),
)
def test_fetch_feed_uses_the_charset_from_the_content_type_header(title, encoding):
    resp = _resp(
        _feed_titled(title, encoding), content_type=f"application/rss+xml; charset={encoding}"
    )
    with patch("requests.get", return_value=resp):
        feed = fetch_feed("http://feed.invalid/rss.xml")
    assert feed["entries"][0]["title"] == title


# Once feedparser is given response headers it also sets `bozo` for a Content-Type
# that is missing or not an XML one, and for a charset it had to override, even
# though it parsed the feed fine. Plenty of servers label feeds text/html, so those
# two must not turn a real feed with no posts into an InvalidFeedError.


@pytest.mark.parametrize(
    "content_type",
    (None, "text/html; charset=UTF-8", "text/plain", "application/octet-stream", "text/xml"),
)
@pytest.mark.parametrize("body", (EMPTY_RSS_FEED, EMPTY_ATOM_FEED), ids=("rss", "atom"))
def test_fetch_feed_accepts_valid_feed_without_posts_whatever_the_content_type(body, content_type):
    with patch("requests.get", return_value=_resp(body, content_type=content_type)):
        assert fetch_feed("http://feed.invalid/rss.xml")["entries"] == []


def test_fetch_feed_accepts_feed_without_posts_when_the_charset_is_overridden():
    """text/xml without a charset means us-ascii by the RFC; feedparser falls back to the
    real encoding and flags the override, which is not a broken feed."""
    body = EMPTY_RSS_FEED.replace(b"Example feed", "Café".encode("utf-8"))
    with patch("requests.get", return_value=_resp(body, content_type="text/xml")):
        feed = fetch_feed("http://feed.invalid/rss.xml")
    assert feed["entries"] == []
    assert feed["feed"]["title"] == "Café"


@pytest.mark.parametrize("content_type", (None, "text/html; charset=UTF-8", "application/rss+xml"))
@patch("align_data.common.retry.time.sleep")
def test_fetch_feed_still_rejects_non_feeds_whatever_the_content_type(mock_sleep, content_type):
    for body in (PARKING_PAGE, b"", MALFORMED_EMPTY_FEED):
        with patch("requests.get", return_value=_resp(body, content_type=content_type)):
            with pytest.raises(InvalidFeedError):
                fetch_feed("http://feed.invalid/rss.xml")


# --- Per-article fetches: retried, and one failure costs one article (review of #263) ---
#
# With a timeout on every fetch, one slow post page raised out of the fetch loop and
# dropped every later post of that blog. Transient errors are retried like feed
# fetches are; if an article still fails only that article is skipped (it is not
# stored, so the next run tries it again). A few failures in a row mean the site
# itself is in trouble, and the blog is given up on rather than waited out post by post.

_TRANSIENT = (
    requests.exceptions.ConnectionError("connection reset"),
    requests.exceptions.ReadTimeout("read timed out"),
)


@patch("align_data.common.retry.time.sleep")
def test_html_dataset_items_list_retries_transient_errors(mock_sleep, html_dataset):
    index = Mock(content="<article>article 1</article>")
    with patch("requests.get", side_effect=[*_TRANSIENT, index]) as mock_get:
        assert [i.text for i in html_dataset.items_list] == ["article 1"]
    assert mock_get.call_count == 3


@patch("align_data.common.retry.time.sleep")
def test_html_dataset_fetch_contents_retries_transient_errors(mock_sleep, html_dataset):
    with patch("requests.get", side_effect=[*_TRANSIENT, Mock(content=SAMPLE_HTML)]) as mock_get:
        contents = html_dataset.fetch_contents("http://example.com/article")
    assert contents == BeautifulSoup(SAMPLE_HTML, "html.parser")
    assert mock_get.call_count == 3


@patch("align_data.common.retry.time.sleep")
def test_rss_dataset_fetch_contents_retries_transient_errors(mock_sleep):
    dataset = RSSDataset(name="bla", url="http://feed.invalid")
    dataset.items = {"http://bla.bla": {"title": "a post"}}
    with patch("requests.get", side_effect=[*_TRANSIENT, Mock(content=SAMPLE_HTML)]) as mock_get:
        contents = dataset.fetch_contents("http://bla.bla")
    assert contents["soup"] == BeautifulSoup(SAMPLE_HTML, "html.parser")
    assert mock_get.call_count == 3


def _site(failing=(), error=None, n=5):
    """A fake `requests.get` for a blog at http://example.com with `n` articles, a0..a{n-1}.

    Fetching an article in `failing` raises `error`. Returns the getter and the list of
    URLs it was asked for."""
    error = error or requests.exceptions.ReadTimeout("read timed out")
    index = "".join(f'<article><a href="/a{i}">article {i}</a></article>' for i in range(n))
    requested = []

    def getter(url, *args, **kwargs):
        requested.append(url)
        if url == "http://example.com":
            return Mock(content=index)
        if url.rsplit("/", 1)[1] in failing:
            raise error
        return Mock(content=SAMPLE_HTML)

    return getter, requested


def _fetched_urls(dataset, into):
    with patch.object(dataset, "_load_outputted_items", return_value=set()):
        for entry in dataset.fetch_entries():
            into.append(entry.url)
    return into


@pytest.mark.parametrize(
    "error, attempts",
    (
        (requests.exceptions.ReadTimeout("read timed out"), 3),
        (requests.exceptions.ConnectionError("connection reset"), 3),
        # not transient, so not retried, but still the failure of one article only
        (requests.exceptions.TooManyRedirects("exceeded 30 redirects"), 1),
    ),
    ids=("timeout", "connection-error", "too-many-redirects"),
)
@patch("align_data.common.retry.time.sleep")
def test_html_dataset_fetch_entries_skips_only_the_article_that_fails(
    mock_sleep, html_dataset, caplog, error, attempts
):
    getter, requested = _site(failing={"a1"}, error=error)
    with patch("requests.get", getter):
        fetched = _fetched_urls(html_dataset, [])

    assert fetched == [f"http://example.com/a{i}" for i in (0, 2, 3, 4)]
    assert requested.count("http://example.com/a1") == attempts
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "http://example.com/a1" in errors[0] and "bla" in errors[0]


@patch("align_data.common.retry.time.sleep")
def test_html_dataset_fetch_entries_gives_up_after_three_failures_in_a_row(
    mock_sleep, html_dataset
):
    getter, requested = _site(failing={"a1", "a2", "a3"}, n=6)
    fetched = []
    with patch("requests.get", getter):
        with pytest.raises(requests.exceptions.ReadTimeout):
            _fetched_urls(html_dataset, fetched)

    # what was fetched before the trouble is kept, and nothing after it is attempted
    assert fetched == ["http://example.com/a0"]
    assert "http://example.com/a4" not in requested
    assert "http://example.com/a5" not in requested


@patch("align_data.common.retry.time.sleep")
def test_html_dataset_fetch_entries_only_counts_failures_in_a_row(mock_sleep, html_dataset):
    getter, _ = _site(failing={"a0", "a1", "a3", "a4", "a6"}, n=8)
    with patch("requests.get", getter):
        fetched = _fetched_urls(html_dataset, [])
    assert fetched == [f"http://example.com/a{i}" for i in (2, 5, 7)]


@patch("align_data.common.retry.time.sleep")
def test_html_dataset_fetch_entries_starts_counting_afresh_each_run(mock_sleep, html_dataset):
    getter, _ = _site(failing={"a3", "a4"})
    with patch("requests.get", getter):
        assert len(_fetched_urls(html_dataset, [])) == 3
        assert len(_fetched_urls(html_dataset, [])) == 3
