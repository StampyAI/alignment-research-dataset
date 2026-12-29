import logging
import os
from unittest.mock import patch, Mock

import feedparser
import pytest
import requests
from bs4 import BeautifulSoup
from dateutil.parser import parse

from align_data import settings
from align_data.common.alignment_dataset import AlignmentDataset, MultiDataset
from align_data.common.html_dataset import HTMLDataset, InvalidFeedError, RSSDataset
from align_data.sources.blogs import (
    BLOG_DATASETS,
    BLOG_REGISTRY,
    AXRPDataset,
    CaradoMoe,
    ColdTakes,
    GenerativeInk,
    GwernBlog,
    MediumParser,
    SubstackBlog,
    WordpressBlog,
    OpenAIResearch,
    DeepMindTechnicalBlog,
    TransformerCircuits,
)
from align_data.sources.blogs.blogs import EleutherAI, GhostBlog


SAMPLE_HTML = """
<div>
  bla bla bla <a href="http://ble.com">a link</a> bla bla
</div>
"""


def test_cold_takes_published_date():
    dataset = ColdTakes(
        name="cold_takes",
        url="https://www.cold-takes.com/",
        authors=["Holden Karnofsky"],
    )

    contents = """
    <article>
        <header>
            <time datetime="2001-02-03"></time>
        </header>
    </article>
    """
    soup = BeautifulSoup(contents, "html.parser")
    assert dataset._get_published_date(soup) == parse("2001-02-03T00:00:00Z")


def test_cold_takes_process_entry():
    dataset = ColdTakes(
        name="cold_takes",
        url="https://www.cold-takes.com/",
        authors=["Holden Karnofsky"],
    )

    item = """
    <article class="feed post tag-implicationsofmostimportantcentury no-image">
      <h2 class="feed-title">How major governments can help with the most important century</h2>
      <a href="/how-governments-can-help-with-the-most-important-century/"></a>
    </article>
    """
    article = """
    <article class="single post featured">
        <header class="single-header kg-canvas">
                <div class="single-meta">
                <span class="single-meta-item single-meta-date">
                        <time datetime="2023-02-28">
                            Feb 28, 2023
                        </time>
                    </span>
                </div>
            <h1 class="single-title">What does Bing Chat tell us about AI risk?</h1>
        </header>
        <div class="single-content kg-canvas u-text-format">
        bla bla bla
        <div style="display:flex; justify-content:center; margin: 0 auto;">
        This is where the social media links will be
        </div>
        <center>Here are disquis comments</center>
        <footer>This is the footer </footer>
    </article>
    """

    with patch("requests.get", return_value=Mock(content=article)):
        assert dataset.process_entry(BeautifulSoup(item, "html.parser")).to_dict() == {
            "authors": ["Holden Karnofsky"],
            "date_published": "2023-02-28T00:00:00Z",
            "id": None,
            "source": "cold_takes",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla",
            "title": "What does Bing Chat tell us about AI risk?",
            "url": "https://www.cold-takes.com/how-governments-can-help-with-the-most-important-century/",
        }


GENERITIVE_INK_HTML = """
<main>
    <article>
    <h1 class="post-title">
        <a href="/posts/anomalous-tokens-reveal-the-original-identities-of-instruct-models/">Anomalous tokens reveal the original identities of Instruct models</a>
    </h1>
    bla bla bla
    </article>
    <div class="post-info">
        <p></svg>2338 Words</p>
        <p>Feb 9, 2023</p>
    </div>
</main>
"""


def test_generative_ink_published_date():
    dataset = GenerativeInk(
        name="generative.ink",
        url="https://generative.ink/posts/",
        authors=["janus"],
    )

    soup = BeautifulSoup(GENERITIVE_INK_HTML, "html.parser")
    assert dataset._get_published_date(soup) == parse("2023-02-09T00:00:00Z")


def test_generative_ink_process_entry():
    dataset = GenerativeInk(
        name="generative.ink",
        url="https://generative.ink/posts/",
        authors=["janus"],
    )

    item = """
    <div class="post on-list">
      <div>
        <span class="post-title"><a href="/posts/simulators/"><strong>Simulators</strong></a></span>
        <span class="post-day" style="float:right">Sep 2</span>
      </div>
    </div>
    """
    with patch("requests.get", return_value=Mock(content=GENERITIVE_INK_HTML)):
        assert dataset.process_entry(BeautifulSoup(item, "html.parser")).to_dict() == {
            "authors": ["janus"],
            "date_published": "2023-02-09T00:00:00Z",
            "id": None,
            "source": "generative.ink",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla",
            "title": "Anomalous tokens reveal the original identities of Instruct models",
            "url": "https://generative.ink/posts/simulators/",
        }


def test_caradomoe_text():
    dataset = CaradoMoe(
        name="carado.moe",
        url="https://carado.moe",
        authors=["Tamsin Leake"],
    )
    contents = f"""
    <div>
        <p class="postmeta"></p>"
        {SAMPLE_HTML}
    </div>
    """
    soup = BeautifulSoup(contents, "html.parser")
    assert dataset._get_text({"soup": soup}) == "bla bla bla [a link](http://ble.com) bla bla"


def test_caradomoe_process_entry():
    dataset = CaradoMoe(
        name="carado.moe",
        url="https://carado.moe",
        authors=["Tamsin Leake"],
    )
    item = {
        "pubDate": "Sat, 10 Jun 2023 07:00:00 -0000",
        "title": "the title",
        "link": "http://example.com/bla",
    }
    dataset.items = {item["link"]: item}
    contents = f"""
    <div>
        <p class="postmeta"></p>"
        {SAMPLE_HTML}
    </div>
    """
    with patch("requests.get", return_value=Mock(content=contents)):
        assert dataset.process_entry(item["link"]).to_dict() == {
            "authors": ["Tamsin Leake"],
            "date_published": "2023-06-10T07:00:00Z",
            "id": None,
            "source": "carado.moe",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla [a link](http://ble.com) bla bla",
            "title": "the title",
            "url": "http://example.com/bla",
        }


GWERN_CONTENTS = f"""
<main>
  <header>
    <h1>The title of the article</h1>
  </header>
  <article>
    <div id="page-metadata">
       <div class="page-metadata-fields">
          <span class="page-date-range">
            <span class="page-creation" title="Date page contents were begun.">
             <em>2021-02-03</em>
            </span>
           –
          <span class="page-source">
            <span class="page-modified" title="Date of last major modification to this page.">
             <em>2023-01-01</em>
            </span>
          </span>
        </span>
      </div>
    </div>
    <div id="markdownBody">
        {SAMPLE_HTML}
    </div>
  </article>
</main>
"""


def test_gwern_get_text():
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])

    soup = BeautifulSoup(GWERN_CONTENTS, "html.parser")
    assert dataset._get_text(soup) == "bla bla bla [a link](http://ble.com) bla bla"


@pytest.mark.parametrize(
    "metadata, date",
    (
        ({"modified": "2022-01-02"}, parse("2022-01-02T00:00:00Z")),
        ({"created": "2022-01-02"}, parse("2022-01-02T00:00:00Z")),
        (
            {"created": "2000-01-01", "modified": "2022-01-02"},
            parse("2022-01-02T00:00:00Z"),
        ),
        ({}, None),
        ({"bla": "asda"}, None),
    ),
)
def test_gwern_get_published_date(metadata, date):
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])

    assert dataset._get_published_date(metadata) == date


def test_gwern_get_article():
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])
    with patch("requests.get", return_value="article contents"):
        assert dataset._get_article("http://bla.com") == "article contents"


def test_gwern_get_metadata():
    text = """
    ---
    title: "The Scaling Hypothesis"
    thumbnail: /doc/ai/nn/transformer/gpt/2020-brown-gpt3-figure13-meanperformancescalingcurve.png
    created: 2020-05-28
    modified: 2022-01-02
    status: finished
    previous: /newsletter/2020/05
    next: /fiction/clippy
    importance: 10
    confidence: likely
    cssExtension: drop-caps-kanzlei
    """
    assert GwernBlog._get_metadata(text) == {
        "confidence": "likely",
        "created": "2020-05-28",
        "cssExtension": "drop-caps-kanzlei",
        "importance": "10",
        "modified": "2022-01-02",
        "next": "/fiction/clippy",
        "previous": "/newsletter/2020/05",
        "status": "finished",
        "thumbnail": "/doc/ai/nn/transformer/gpt/2020-brown-gpt3-figure13-meanperformancescalingcurve.png",
        "title": '"The Scaling Hypothesis"',
    }


def test_gwern_process_markdown():
    text = f"""
    ---
    title: "The Scaling Hypothesis"
    created: 2020-05-28
    ...
    {SAMPLE_HTML}
    """
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])

    assert dataset._process_markdown("http://article.url", Mock(text=text)).to_dict() == {
        "authors": ["Gwern Branwen"],
        "date_published": "2020-05-28T00:00:00Z",
        "id": None,
        "source": "gwern_blog",
        "source_type": "blog",
        "summaries": [],
        "text": "bla bla bla [a link](http://ble.com) bla bla",
        "title": '"The Scaling Hypothesis"',
        "url": "http://article.url",
    }


def test_gwern_process_entry_markdown():
    text = f"""
    ---
    title: "The Scaling Hypothesis"
    created: 2020-05-28
    ...
    {SAMPLE_HTML}
    """
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])

    with patch("requests.get", return_value=Mock(text=text, status_code=200, headers={})):
        assert dataset.process_entry("http://article.url").to_dict() == {
            "authors": ["Gwern Branwen"],
            "date_published": "2020-05-28T00:00:00Z",
            "id": None,
            "source": "gwern_blog",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla [a link](http://ble.com) bla bla",
            "title": '"The Scaling Hypothesis"',
            "url": "http://article.url",
        }


def test_gwern_process_entry_html():
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])

    with patch(
        "requests.get",
        return_value=Mock(
            content=GWERN_CONTENTS,
            status_code=200,
            headers={"Content-Type": "text/html"},
        ),
    ):
        assert dataset.process_entry("http://article.url").to_dict() == {
            "authors": ["Gwern Branwen"],
            "date_published": "2023-01-01T00:00:00Z",
            "id": None,
            "source": "gwern_blog",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla [a link](http://ble.com) bla bla",
            "title": "The title of the article",
            "url": "http://article.url",
        }


def test_gwern_process_entry_erro():
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])

    with patch("requests.get", return_value=Mock(status_code=404)):
        assert dataset.process_entry("http://article.url") is None


MEDIUM_HTML = f"""
    <article>
      <div>
        <h1>This is the title</h1>
        <div>
          <span>Some random thing</span>
          <span>another random thing</span>
          <span>Oct 7, 2023</span>
          <span>more random stuff</span>
         </div>
       </div>
       {SAMPLE_HTML}
    </article>
    """


def test_medium_get_published_date():
    dataset = MediumParser(
        name="deepmind_blog", url="https://bla.medium.com/", authors=["mr Blobby"]
    )

    soup = BeautifulSoup(MEDIUM_HTML, "html.parser")
    assert dataset._get_published_date(soup) == parse("2023-10-07T00:00:00Z")


def test_medium_get_text():
    dataset = MediumParser(
        name="deepmind_blog", url="https://bla.medium.com/", authors=["mr Blobby"]
    )

    soup = BeautifulSoup(MEDIUM_HTML, "html.parser")
    soup.find("h1").extract()
    assert dataset._get_text(soup) == "bla bla bla [a link](http://ble.com) bla bla"


def test_medium_process_entry():
    dataset = MediumParser(
        name="deepmind_blog", url="https://bla.medium.com/", authors=["mr Blobby"]
    )

    item = """
    <article>
       <a href="/discovering-when-an-agent-is-present-in-a-system-41154de11e7b"></a>
       <h2>Discovering when an agent is present in a system</h2>
    </article>
    """
    with patch("requests.get", return_value=Mock(content=MEDIUM_HTML)):
        assert dataset.process_entry(BeautifulSoup(item, "html.parser")).to_dict() == {
            "authors": ["mr Blobby"],
            "date_published": "2023-10-07T00:00:00Z",
            "id": None,
            "source": "deepmind_blog",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla [a link](http://ble.com) bla bla",
            "title": "This is the title",
            "url": "https://bla.medium.com/discovering-when-an-agent-is-present-in-a-system-41154de11e7b",
        }


def test_substack_blog_process_entry(fake_response):
    dataset = SubstackBlog(name="blog", url="https://blog.substack.com")
    contents = {
        "entries": [
            {
                "link": "http://example.org/bla",
                "title": "the article title",
                "pubDate": "Mon, 26 Jun 2023 13:40:01 GMT",
                "description": "the articles description",
                "content": [{"value": SAMPLE_HTML}],
                "authors": [{"name": "mr Blobby"}],
            }
        ]
    }
    # Setup the items list contents
    with patch("requests.get", return_value=fake_response()), patch(
        "feedparser.parse", return_value=contents
    ):
        dataset.items_list

    assert dataset.process_entry("http://example.org/bla").to_dict() == {
        "authors": ["mr Blobby"],
        "date_published": "2023-06-26T13:40:01Z",
        "id": None,
        "source": "blog",
        "source_type": "blog",
        "summaries": [],
        "text": "bla bla bla [a link](http://ble.com) bla bla",
        "title": "the article title",
        "url": "http://example.org/bla",
    }


def test_substack_blog_without_byline_uses_default_authors(fake_response):
    # Substack leaves <dc:creator> out of the feed for some posts, e.g. Transformer's op-eds
    feed = b"""<?xml version="1.0" encoding="UTF-8"?>
    <rss xmlns:dc="http://purl.org/dc/elements/1.1/" version="2.0"
         xmlns:content="http://purl.org/rss/1.0/modules/content/"><channel><title>Blog</title>
      <item><title>Signed</title><link>https://blog.invalid/p/signed</link>
        <dc:creator>mr Blobby</dc:creator><content:encoded>bla</content:encoded></item>
      <item><title>Unsigned</title><link>https://blog.invalid/p/unsigned</link>
        <content:encoded>bla</content:encoded></item>
    </channel></rss>"""
    dataset = SubstackBlog(name="blog", url="https://blog.invalid", authors=["The Blog"])
    with patch("requests.get", return_value=fake_response(feed)):
        dataset.items_list

    def authors(url):
        return dataset.process_entry(url).to_dict()["authors"]

    assert authors("https://blog.invalid/p/signed") == ["mr Blobby"]
    assert authors("https://blog.invalid/p/unsigned") == ["The Blog"]


@pytest.mark.parametrize(
    "name, feed_url",
    (
        ("ai_safety_newsletter", "https://newsletter.safe.ai/feed"),
        ("transformer_news", "https://www.transformernews.ai/feed"),
        ("ai_futures_project", "https://blog.aifutures.org/feed"),
    ),
)
def test_newsletters_are_registered_in_blogs(name, feed_url):
    blogs = _blogs_multidataset()
    dataset = dict(zip(blogs.names, blogs.datasets))[name]
    assert isinstance(dataset, SubstackBlog)
    assert dataset.feed_url == feed_url


WORDPRESS_FEED = {
    "entries": [
        {
            "title": "Prospiracy Theory",
            "link": "https://www.yudkowsky.net/other/fiction/prospiracy-theory",
            "authors": [{"name": "Eliezer S. Yudkowsky"}],
            "published": "Fri, 04 Sep 2020 04:11:23 +0000",
            "summary": "Rwanda and I sat on a park bench. Above us the birds flutteredgracefully through a shamefully blue s",
            "content": [{"value": SAMPLE_HTML}],
        },
    ],
    "feed": {
        "title": "Eliezer S. Yudkowsky",
        "link": "https://www.yudkowsky.net",
    },
    "headers": {"link": '<https://www.yudkowsky.net/wp-json/>; rel="https://api.w.org/"'},
}


def test_wordpress_blog_setup():
    blog = WordpressBlog(
        name="blog_name",
        url="https://www.bla.yudkowsky.net",
    )
    assert blog.feed_url == "https://www.bla.yudkowsky.net/feed"
    assert blog.name == "blog_name"


@patch("requests.get", return_value=Mock(content=b""))
@patch("feedparser.parse", return_value=WORDPRESS_FEED)
def test_wordpress_blog_items_list(feedparser_parse, requests_get):
    blog = WordpressBlog(name="blog", url="https://www.bla.yudkowsky.net")
    assert blog.items_list == ["https://www.yudkowsky.net/other/fiction/prospiracy-theory"]


def test_wordpress_blog_get_item_key():
    blog = WordpressBlog(
        name="blog",
        url="https://www.bla.yudkowsky.net",
    )
    item = {"title": "Test Entry"}
    assert item == blog.get_item_key(item)


def test_wordpress_blog_get_published_date():
    blog = WordpressBlog(
        name="blog",
        url="https://www.bla.yudkowsky.net",
    )
    date_published = blog._get_published_date({"published": "Mon, 26 Jun 2023 13:40:01 +0000"})
    assert date_published == parse("2023-06-26T13:40:01Z")


@patch("requests.get", return_value=Mock(content=b""))
@patch("feedparser.parse", return_value=WORDPRESS_FEED)
def test_wordpress_blog_process_entry(feedparser_parse, requests_get):
    blog = WordpressBlog(
        name="blog_name",
        url="https://www.bla.yudkowsky.net",
    )
    blog.items = {i["link"]: i for i in WORDPRESS_FEED["entries"]}
    entry = blog.process_entry("https://www.yudkowsky.net/other/fiction/prospiracy-theory")
    assert entry.to_dict() == {
        "authors": ["Eliezer S. Yudkowsky"],
        "date_published": "2020-09-04T04:11:23Z",
        "id": None,
        "source": "blog_name",
        "source_type": "blog",
        "summaries": [],
        "text": "bla bla bla [a link](http://ble.com) bla bla",
        "title": "Prospiracy Theory",
        "url": "https://www.yudkowsky.net/other/fiction/prospiracy-theory",
    }


ELEUTHER_HTML = """
    <article class="post-single">
      <header class="post-header">
        <h1 class="post-title">Minetester: A fully open RL environment built on Minetest</h1>
        <div class="post-description">An overview of the minetester and preliminary work</div>
        <div class="post-meta">July 8, 2023&nbsp;·&nbsp;Curtis Huebner, Robert Klassert, Stepan Shabalin, Edwin Fennell, Delta Hessler
</div>
      </header>
      <div class="post-content">
        bla bla bla
      </div>
    </article>
"""


def test_eleutherai_get_published_date():
    dataset = EleutherAI(name="eleuther", url="http://bla.bla")

    soup = BeautifulSoup(ELEUTHER_HTML, "html.parser")
    assert dataset._get_published_date(soup) == parse("2023-07-08T00:00:00Z")


def test_eleutherai_extract_authors():
    dataset = EleutherAI(name="eleuther", url="http://bla.bla")

    soup = BeautifulSoup(ELEUTHER_HTML, "html.parser")
    assert dataset.extract_authors(soup) == [
        "Curtis Huebner",
        "Robert Klassert",
        "Stepan Shabalin",
        "Edwin Fennell",
        "Delta Hessler",
    ]


def test_eleutherai_process_entry():
    dataset = EleutherAI(name="eleuther", url="http://bla.bla")

    article = BeautifulSoup('<a href="bla.bla"></a>', "html.parser")
    with patch("requests.get", return_value=Mock(content=ELEUTHER_HTML)):
        assert dataset.process_entry(article).to_dict() == {
            "authors": [
                "Curtis Huebner",
                "Robert Klassert",
                "Stepan Shabalin",
                "Edwin Fennell",
                "Delta Hessler",
            ],
            "date_published": "2023-07-08T00:00:00Z",
            "id": None,
            "source": "eleuther",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla",
            "title": "Minetester: A fully open RL environment built on Minetest",
            "url": "http://bla.bla/bla.bla",
        }


OPENAI_HTML = """
<div class="container">
  <div class="cols-container">
    <span class="f-meta-2">July 6, 2023</span>
    <a class="ui-link" href="https://arxiv.org">Read paper</a>
  </div>
  <div>
    <div>Authors</div>
    <div>
      <div class="f-body-1"><p>Mr. Blobby<br>John Snow (Westeros)</p>
    </div>
  </div>
</div>
"""


def test_openai_research_get_published_date():
    dataset = OpenAIResearch(name="openai", url="bla.bla")

    soup = BeautifulSoup(OPENAI_HTML, "html.parser")
    assert dataset._get_published_date(soup) == parse("2023-07-06T00:00:00Z")


def test_openai_research_get_text():
    dataset = OpenAIResearch(name="openai", url="bla.bla")

    soup = BeautifulSoup(OPENAI_HTML, "html.parser")
    parsers = {"arxiv.org": lambda _: {"text": "bla bla bla"}}
    with patch("requests.head", return_value=Mock(headers={"Content-Type": "text/html"})):
        with patch("align_data.sources.articles.parsers.PDF_PARSERS", parsers):
            assert dataset._get_text(soup) == "bla bla bla"


@pytest.mark.parametrize(
    "html, expected",
    (
        (
            """<div>
          <div>Authors</div>
          <div>
             <div class="f-body-1"><p>Mr. Blobby<br>John Snow (Westeros)</p>
          </div>
        </div>
        """,
            ["Mr. Blobby", "John Snow"],
        ),
        (
            """<div>
          <div>Acknowledgments</div>
          <div>
             <div class="f-body-1"><p>Mr. Blobby<br>John Snow (Westeros)</p>
          </div>
        </div>
        """,
            ["Mr. Blobby", "John Snow"],
        ),
        (
            """<div>
          <div>Bla Bla Bla</div>
          <div>
             <div class="f-body-1"><p>Mr. Blobby<br>John Snow (Westeros)</p>
          </div>
        </div>
        """,
            ["OpenAI Research"],
        ),
    ),
)
def test_openai_research_extract_authors(html, expected):
    dataset = OpenAIResearch(name="openai", url="bla.bla")

    soup = BeautifulSoup(html, "html.parser")
    assert dataset.extract_authors(soup) == expected


def test_openai_research_process_entry():
    dataset = OpenAIResearch(name="openai", url="bla.bla")

    soup = BeautifulSoup(OPENAI_HTML, "html.parser")
    parsers = {"arxiv.org": lambda _: {"text": "bla bla bla"}}
    with patch("requests.head", return_value=Mock(headers={"Content-Type": "text/html"})):
        with patch("requests.get", return_value=Mock(content=OPENAI_HTML)):
            with patch("align_data.sources.articles.parsers.PDF_PARSERS", parsers):
                assert dataset.process_entry(soup).to_dict() == {
                    "authors": ["Mr. Blobby", "John Snow"],
                    "date_published": "2023-07-06T00:00:00Z",
                    "id": None,
                    "source": "openai",
                    "source_type": "blog",
                    "summaries": [],
                    "text": "bla bla bla",
                    "title": None,
                    "url": "https://arxiv.org",
                }


def test_deepmind_technical_items_list():
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")

    def getter(url, *args, **params):
        page = params.get("params")["73df3071_page"]
        if page < 3:
            html = "".join(
                f'<div class="w-dyn-item"><div class="c_card_list__item__blog">{i}</div></div>'
                for i in range(page * 10 - 10, page * 10)
            )
            return Mock(content=f"<div>{html}</div>")
        return Mock(content="")

    with patch("requests.get", getter):
        assert [str(i) for i in dataset.items_list] == [
            f'<div class="c_card_list__item__blog">{i}</div>' for i in range(0, 20)
        ]


DEEPMIND_HTML = """
<div>
  <div class="c_banner__blog__card">
    <h2>title!</h2>
    <div class="c_banner__blog__card__meta">July 11, 2023</div>
  </div>
  <div class="c_rich-text__cms">
    bla bla bla
    <div class="article-gtag-buttons">
       this should be ignored
    </div>
   </div>
   <div class="c_cms_content__meta__wrapper">
     <div>Authors</div>
     <div>Mr. Blobby, John Snow</div>
  </div>
</div>
"""


def test_deepmind_technical_get_published_date():
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")
    soup = BeautifulSoup(DEEPMIND_HTML, "html.parser")
    assert dataset._get_published_date(soup) == parse("2023-07-11T00:00:00Z")


def test_deepmind_technical_extract_authors():
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")
    soup = BeautifulSoup(DEEPMIND_HTML, "html.parser")
    assert dataset.extract_authors(soup) == ["Mr. Blobby", "John Snow"]


def test_deepmind_technical_proces_entry():
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")
    soup = BeautifulSoup('<div><a href="http://bla.bl"></a></div>', "html.parser")
    with patch("requests.get", return_value=Mock(content=DEEPMIND_HTML)):
        assert dataset.process_entry(soup).to_dict() == {
            "authors": ["Mr. Blobby", "John Snow"],
            "date_published": "2023-07-11T00:00:00Z",
            "id": None,
            "source": "bla",
            "source_type": "blog",
            "summaries": [],
            "text": "bla bla bla",
            "title": "title!",
            "url": "http://bla.bl",
        }


TRANSFORMER_CIRCUITS_HTML = """<html>
  <head>
    <title>This is the title</title>
  </head>
  <body>
     <d-title>
            <h1>This is also the title</h1>
      </d-title>
      <div class="d-byline-container base-grid">
         <div class="d-byline">
            <div class="authors" style="grid-area: authors">
               <h3>Authors</h3>
               <div>
                 <span class="author"><a href="https://nelhage.com/">Nelson Elhage<sup>∗</sup></a>,</span>
                 <span class="author">Robert Lasenby,</span>
                 <span class="author"><a href="https://colah.github.io/">Christopher Olah<sup>‡</sup></a></span>
               </div>
             </div>
             <div class="affiliations" style="grid-area: affiliations">
                <h3>Affiliation</h3>
                <div><a href="https://www.anthropic.com/">Anthropic</a></div>
             </div>
             <div class="published" style="grid-area: published">
                <h3>Published</h3>
                <div>March 16, 2023</div>
             </div>
           </div>
         </div>
      </div>
      <d-article>
         This is where the text goes. With a <a href="bla.com">link</a> to test
      </d-article>
  </body>
</html>
"""


def test_transformer_circuits_item_key():
    dataset = TransformerCircuits(url="http://bla.com", name="ble")
    html = """<div>
    <a class="paper" href="2023/july-update/index.html">
        <h3>Circuits Updates — July 2023</h3>
        <div class="byline"></div>
        <div class="description">
        A collection of small updates from the Anthropic Interpretability Team.
        </div>
    </a></div>"""
    assert (
        dataset.get_item_key(BeautifulSoup(html, "html.parser").find("a"))
        == "http://bla.com/2023/july-update/index.html"
    )


def test_transformer_circuits_item_list():
    dataset = TransformerCircuits(url="http://bla.com", name="ble")
    html = """<div>
    <div class="toc">
        <a href="item1.html"></a>
        <a href="item2.html"></a>
        <a href="item3.html"></a>
        <a href="http://bla.com/item4.html"></a>

        <a href="http://this.will.be.skipped"></a>
    </div></div>"""
    with patch("requests.get", return_value=Mock(content=html)):
        assert [i.get("href") for i in dataset.items_list] == [
            "item1.html",
            "item2.html",
            "item3.html",
            "http://bla.com/item4.html",
        ]


def test_transformer_circuits_get_title():
    dataset = TransformerCircuits(url="http://bla.com", name="ble")
    soup = BeautifulSoup(TRANSFORMER_CIRCUITS_HTML, "html.parser")
    assert dataset._get_title(soup) == "This is the title"


def test_transformer_circuits_get_published_date():
    dataset = TransformerCircuits(url="http://bla.com", name="ble")
    soup = BeautifulSoup(TRANSFORMER_CIRCUITS_HTML, "html.parser")
    assert dataset._get_published_date(soup).isoformat() == "2023-03-16T00:00:00+00:00"


def test_transformer_circuits_get_text():
    dataset = TransformerCircuits(url="http://bla.com", name="ble")
    soup = BeautifulSoup(TRANSFORMER_CIRCUITS_HTML, "html.parser")
    assert dataset._get_text(soup) == "This is where the text goes. With a [link](bla.com) to test"


def test_transformer_circuits_process_item():
    dataset = TransformerCircuits(url="http://bla.com", name="ble")
    item = BeautifulSoup('<a href="ble/bla"</a>', "html.parser").find("a")
    with patch("requests.get", return_value=Mock(content=TRANSFORMER_CIRCUITS_HTML)):
        assert dataset.process_entry(item).to_dict() == {
            "authors": ["Nelson Elhage", "Robert Lasenby", "Christopher Olah"],
            "date_published": "2023-03-16T00:00:00Z",
            "id": None,
            "source": "ble",
            "source_type": "blog",
            "summaries": [],
            "text": "This is where the text goes. With a [link](bla.com) to test",
            "title": "This is the title",
            "url": "http://bla.com/ble/bla",
        }


@pytest.mark.parametrize('url, expected', (
    ('/a/path', 'https://ble.ble.com/a/path'),
    ('http://ble.ble.com/bla', 'http://ble.ble.com/bla'),
    ('https://ble.ble.com/bla', 'https://ble.ble.com/bla'),
))
def test_axrp_dataset_extract_item_url(url, expected):
    dataset = AXRPDataset(name='bla', url='https://ble.ble.com')
    assert dataset._extract_item_url({'link': url}) == expected


@pytest.mark.parametrize(
    "item, expected",
    (
        ({}, ["default authors"]),
        ({"authors": []}, ["default authors"]),
        ({"authors": [{"bla": "bla"}]}, ["default authors"]),
        ({"authors": [{"name": ""}]}, ["default authors"]),
        ({"authors": [{"name": "    \t    \n"}]}, ["default authors"]),
        ({"title": "bla bla bla"}, ["default authors"]),
        ({"title": "bla bla bla with"}, ["default authors"]),
        ({"title": "bla bla bla with     \t    \n"}, ["default authors"]),
        ({"authors": [{"name": "mr. blobby"}]}, ["mr. blobby"]),
        ({"authors": [{"name": "mr. blobby"}, {"name": "janek"}]}, ["mr. blobby", "janek"]),
        ({"title": "bla bla bla with your momma"}, ["default authors", "your momma"]),
    ),
)
def test_axrp_dataset_extract_authors(item, expected):
    dataset = AXRPDataset(name="bla", url="https://ble.ble.com", authors=["default authors"])
    assert dataset.extract_authors(item) == expected


def test_axrp_dataset_process_entry():
    dataset = AXRPDataset(name="bla", url="https://ble.ble.com", authors=["default authors"])
    url = "https://ble.ble.com/ble/ble"
    dataset.items = {
        url: {
            "content": [{"value": "bla bla"}],
            "link": "/ble/ble",
            "published": "2023-07-27T03:50:00+00:00",
            "title": "Something or other with your momma",
        }
    }
    assert dataset.process_entry(url).to_dict() == {
        "authors": ["default authors", "your momma"],
        "date_published": "2023-07-27T03:50:00Z",
        "id": None,
        "source": "bla",
        "source_type": "blog",
        "summaries": [],
        "text": "bla bla",
        "title": "Something or other with your momma",
        "url": "https://ble.ble.com/ble/ble",
    }


# Lennart Heim's blog (blog.heim.xyz) - a Ghost blog. The fixture is a copy of the live RSS
# feed trimmed to two entries with shortened bodies.
FIXTURES_DIR = os.path.join(os.path.dirname(__file__), "fixtures")
HEIM_FEED = os.path.join(FIXTURES_DIR, "heim_feed.xml")
HEIM_POSTS = [
    "https://blog.heim.xyz/chinas-ai-models-are-closing-the-gap/",
    "https://blog.heim.xyz/share-of-ai-chips/",
]

_real_feedparser_parse = feedparser.parse


def _blogs_multidataset():
    return next(d for d in BLOG_REGISTRY if d.name == "blogs")


def test_blog_dataset_names_are_unique():
    names = [dataset.name for dataset in BLOG_DATASETS]
    assert sorted(names) == sorted(set(names))


def test_heim_blog_is_registered_in_blogs():
    blogs = _blogs_multidataset()
    assert "heim_blog" in blogs.names
    dataset = dict(zip(blogs.names, blogs.datasets))["heim_blog"]
    assert isinstance(dataset, GhostBlog)
    assert dataset.url == "https://blog.heim.xyz"
    assert dataset.feed_url == "https://blog.heim.xyz/rss/"
    assert dataset.authors == ["Lennart Heim"]


@pytest.fixture
def heim_blog(fake_response):
    # A fresh instance, so that nothing leaks into the shared one in BLOG_DATASETS
    dataset = GhostBlog(name="heim_blog", url="https://blog.heim.xyz", authors=["Lennart Heim"])
    # Serve the saved feed instead of hitting the network
    with open(HEIM_FEED, "rb") as f:
        feed = f.read()
    with patch("requests.get", return_value=fake_response(feed)) as mock_get:
        dataset.items_list
    mock_get.assert_called_once()
    assert mock_get.call_args.args[0] == "https://blog.heim.xyz/rss/"
    assert mock_get.call_args.kwargs["timeout"] == settings.REQUEST_TIMEOUT
    return dataset


def test_heim_blog_fixture_leaves_registered_dataset_alone(heim_blog):
    blogs = _blogs_multidataset()
    registered = dict(zip(blogs.names, blogs.datasets))["heim_blog"]
    assert registered is not heim_blog
    assert not getattr(registered, "items", None)


def test_heim_fixture_is_well_formed():
    feed = _real_feedparser_parse(HEIM_FEED)
    assert not feed.bozo, getattr(feed, "bozo_exception", None)
    assert feed.feed["title"] == "Blog - Lennart Heim"


def test_heim_blog_items_list(heim_blog):
    assert list(heim_blog.items) == HEIM_POSTS


def test_heim_blog_process_entry(heim_blog):
    entry = heim_blog.process_entry(HEIM_POSTS[0]).to_dict()
    text = entry.pop("text")
    assert entry == {
        "authors": ["Lennart Heim"],
        "date_published": "2025-04-29T05:51:00Z",
        "id": None,
        "source": "heim_blog",
        "source_type": "blog",
        "summaries": [],
        "title": "China's AI Models Are Closing the Gap—But America’s Real Advantage Lies Elsewhere",
        "url": HEIM_POSTS[0],
    }
    # Full text comes from the feed itself (content:encoded), with no extra page fetch
    # ... and the cover image that Ghost puts in front of the post body is left out
    assert text.startswith(
        "*This commentary originally appeared on* [*ChinaTalk*](https://www.chinatalk.media/"
    )
    assert "storage.ghost.io" not in text
    assert text.endswith("overreacting to predictable Chinese advancements.")


def test_heim_blog_process_entry_second_post(heim_blog):
    entry = heim_blog.process_entry(HEIM_POSTS[1]).to_dict()
    assert entry["authors"] == ["Lennart Heim"]
    assert entry["title"] == "What share of all chips are high-end data center AI chips?"
    assert entry["date_published"] == "2024-02-01T19:13:06Z"
    assert entry["url"] == HEIM_POSTS[1]
    assert entry["text"].startswith("*by Lennart Heim and Konstantin Pilz.*")
    assert entry["text"].endswith("### Share of data center AI chips of high-end chips")


def _ghost_text(html, ignored_selectors=()):
    dataset = GhostBlog(name="bla", url="https://ble.ble.com")
    dataset.ignored_selectors = list(ignored_selectors)
    return dataset._get_text({"content": [{"value": html}]})


def test_ghost_blog_drops_leading_cover_image():
    html = '<img alt="The title" src="https://ble.ble.com/cover.jpg" /><p>bla</p>'
    assert _ghost_text(html) == "bla"


def test_ghost_blog_drops_cover_image_after_whitespace():
    assert _ghost_text('\n  <img src="https://ble.ble.com/cover.jpg" />\n<p>bla</p>') == "bla"


def test_ghost_blog_drops_only_the_first_image():
    html = (
        '<img src="https://ble.ble.com/cover.jpg" />'
        '<img src="https://ble.ble.com/2.jpg" />'
        "<p>bla</p>"
    )
    assert _ghost_text(html) == "![](https://ble.ble.com/2.jpg)bla"


@pytest.mark.parametrize(
    "html, text",
    (
        # no cover image at all
        ("<p>bla</p>", "bla"),
        # an image further down is part of the post
        (
            '<p>bla</p><img alt="fig" src="https://ble.ble.com/fig.jpg" />',
            "bla\n\n![fig](https://ble.ble.com/fig.jpg)",
        ),
        # an image card in the post body is wrapped in a <figure>, so it is not a cover image
        (
            '<figure><img alt="fig" src="https://ble.ble.com/fig.jpg" /></figure><p>bla</p>',
            "![fig](https://ble.ble.com/fig.jpg)bla",
        ),
        # text in front of the image means the image is not leading
        (
            'intro <img alt="fig" src="https://ble.ble.com/fig.jpg" />',
            "intro ![fig](https://ble.ble.com/fig.jpg)",
        ),
    ),
)
def test_ghost_blog_keeps_other_images(html, text):
    assert _ghost_text(html) == text


def test_ghost_blog_cover_image_dropped_before_ignored_selectors():
    html = (
        '<img src="https://ble.ble.com/cover.jpg" />'
        "<p>bla</p>"
        '<div class="subscribe">Subscribe</div>'
    )
    assert _ghost_text(html, ignored_selectors=["div.subscribe"]) == "bla"


@pytest.mark.parametrize("item", ({}, {"content": []}, {"content": [{"value": ""}]}))
def test_ghost_blog_get_text_missing(item):
    dataset = GhostBlog(name="bla", url="https://ble.ble.com")
    assert not dataset._get_text(item)


# --- Network timeouts and loud feed failures (#254) ---------------------------


def _wp_feed(title, link):
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>{title}</title>
    <link>https://www.bla.yudkowsky.net</link>
    <item><title>{title}</title><link>{link}</link></item>
  </channel>
</rss>
""".encode()


def test_wordpress_blog_items_list_stops_on_404_past_last_page(fake_response):
    """WordPress answers `/feed?paged=N` past the last page with a 404 (checked live
    2026-11-11). That 404 ends pagination and must not be mistaken for a dead feed."""
    blog = WordpressBlog(name="blog", url="https://www.bla.yudkowsky.net")
    pages = {
        1: fake_response(_wp_feed("Blog", "https://www.bla.yudkowsky.net/post-1")),
        2: fake_response(_wp_feed("Blog - Page 2", "https://www.bla.yudkowsky.net/post-2")),
        3: fake_response(status=404),
    }

    def getter(url, *args, **kwargs):
        assert kwargs["timeout"] == settings.REQUEST_TIMEOUT
        return pages[int(url.rsplit("paged=", 1)[1])]

    with patch("requests.get", getter):
        assert blog.items_list == [
            "https://www.bla.yudkowsky.net/post-1",
            "https://www.bla.yudkowsky.net/post-2",
        ]


def test_wordpress_blog_items_list_raises_when_feed_is_dead(fake_response):
    """A 404 on the *first* page means the feed URL is broken: loud, not an empty blog."""
    blog = WordpressBlog(name="blog", url="https://www.bla.yudkowsky.net")
    with patch("requests.get", return_value=fake_response(status=404)):
        with pytest.raises(requests.exceptions.HTTPError):
            blog.items_list


def test_wordpress_blog_items_list_raises_when_feed_is_not_a_feed(fake_response):
    """A first page that answers 200 with something other than a feed (e.g. a parked
    domain) is loud too, not an empty blog."""
    blog = WordpressBlog(name="blog", url="https://www.bla.yudkowsky.net")
    page = b"<!DOCTYPE html><html><head><title>Parked</title></head><body><p>Parked<br></body></html>"
    with patch("requests.get", return_value=fake_response(page)):
        with pytest.raises(InvalidFeedError):
            blog.items_list


# A later page failing must not cost the pages already fetched (review of #263).
# Only the first page failing means the feed itself is broken.

_WP_PARKED = b"<!DOCTYPE html><html><head><title>Parked</title></head><body><p>Parked<br></body></html>"
# what the failing page does: the arguments of a fake response, or an exception to raise
_WP_LATER_PAGE_FAILURES = {
    "403": {"status": 403},
    "500": {"status": 500},
    "503": {"status": 503},
    "timeout": requests.exceptions.ReadTimeout("read timed out"),
    "connection-error": requests.exceptions.ConnectionError("connection reset"),
}
# The ways a WordPress site says "no more pages" (second review of #263). The blogs we
# fetch all answer 404 (checked live 2026-11-29), but others answer 410, or 200 with the
# theme's "nothing found" page or the homepage. After the first page none of these is a
# failure: reporting one would keep the standing issue open for good.
_WP_END_OF_PAGINATION = {
    "404": {"status": 404},
    "410": {"status": 410},
    "not-a-feed": {"content": _WP_PARKED},
}
_WP_FIRST_PAGE_FAILURES = {**_WP_LATER_PAGE_FAILURES, **_WP_END_OF_PAGINATION}


def _wp_getter(pages):
    """A fake `requests.get` serving `pages` by page number; an exception is raised instead."""

    def getter(url, *args, **kwargs):
        page = pages[int(url.rsplit("paged=", 1)[1])]
        if isinstance(page, Exception):
            raise page
        return page

    return getter


@pytest.mark.parametrize("failure", _WP_LATER_PAGE_FAILURES.values(), ids=_WP_LATER_PAGE_FAILURES)
@patch("align_data.common.retry.time.sleep")
def test_wordpress_blog_items_list_keeps_earlier_pages_when_a_later_page_fails(
    mock_sleep, failure, caplog, fake_response
):
    blog = WordpressBlog(name="blog", url="https://www.bla.yudkowsky.net")
    pages = {
        1: fake_response(_wp_feed("Blog", "https://www.bla.yudkowsky.net/post-1")),
        2: fake_response(_wp_feed("Blog - Page 2", "https://www.bla.yudkowsky.net/post-2")),
        3: failure if isinstance(failure, Exception) else fake_response(**failure),
    }
    with caplog.at_level(logging.INFO), patch("requests.get", _wp_getter(pages)):
        assert blog.items_list == [
            "https://www.bla.yudkowsky.net/post-1",
            "https://www.bla.yudkowsky.net/post-2",
        ]

    # unlike the 404 that ends every WordPress feed, this is a failure and is logged as one
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "blog" in errors[0] and "page 3" in errors[0]
    # and it is kept for the end-of-run report
    problems = blog.take_problems()
    assert len(problems) == 1 and "page 3" in problems[0]


@pytest.mark.parametrize("failure", _WP_FIRST_PAGE_FAILURES.values(), ids=_WP_FIRST_PAGE_FAILURES)
@patch("align_data.common.retry.time.sleep")
def test_wordpress_blog_items_list_raises_when_the_first_page_fails(
    mock_sleep, failure, fake_response
):
    blog = WordpressBlog(name="blog", url="https://www.bla.yudkowsky.net")
    page = failure if isinstance(failure, Exception) else fake_response(**failure)
    with patch("requests.get", _wp_getter({1: page})):
        with pytest.raises((requests.exceptions.RequestException, InvalidFeedError)):
            blog.items_list


@pytest.mark.parametrize("answer", _WP_END_OF_PAGINATION.values(), ids=_WP_END_OF_PAGINATION)
def test_wordpress_blog_items_list_end_of_pagination_is_not_a_problem(
    answer, caplog, fake_response
):
    blog = WordpressBlog(name="blog", url="https://www.bla.yudkowsky.net")
    pages = {
        1: fake_response(_wp_feed("Blog", "https://www.bla.yudkowsky.net/post-1")),
        2: fake_response(**answer),
    }
    with caplog.at_level(logging.INFO), patch("requests.get", _wp_getter(pages)):
        assert blog.items_list == ["https://www.bla.yudkowsky.net/post-1"]
    # nothing for the log's errors or for the end-of-run report...
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert blog.take_problems() == []
    # ...but the log still says where pagination stopped
    stops = [r.getMessage() for r in caplog.records if "stopping pagination" in r.getMessage()]
    assert len(stops) == 1 and "blog" in stops[0] and "page 2" in stops[0]


def test_deepmind_technical_items_list_passes_timeout():
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")
    with patch("requests.get", return_value=Mock(content="")) as mock_get:
        assert dataset.items_list == []
    assert mock_get.call_args.kwargs["timeout"] == settings.REQUEST_TIMEOUT


def test_gwern_get_article_passes_timeout():
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])
    with patch("requests.get", return_value="article contents") as mock_get:
        dataset._get_article("http://bla.com")
    assert mock_get.call_args.kwargs["timeout"] == settings.REQUEST_TIMEOUT


# --- Per-article and listing fetches are retried (review of #263) --------------

_TRANSIENT = (
    requests.exceptions.ConnectionError("connection reset"),
    requests.exceptions.ReadTimeout("read timed out"),
)
_GWERN_MARKDOWN = f"""
    ---
    title: "The Scaling Hypothesis"
    created: 2020-05-28
    ...
    {SAMPLE_HTML}
    """


@patch("align_data.common.retry.time.sleep")
def test_gwern_get_article_retries_transient_errors(mock_sleep):
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])
    with patch("requests.get", side_effect=[*_TRANSIENT, "article contents"]) as mock_get:
        assert dataset._get_article("http://bla.com") == "article contents"
    assert mock_get.call_count == 3


@patch("align_data.common.retry.time.sleep")
def test_gwern_fetch_entries_skips_only_the_article_that_fails(mock_sleep):
    dataset = GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"])
    dataset.COOLDOWN = 0

    def getter(url, *args, **kwargs):
        if "Clippy" in url:
            raise requests.exceptions.ReadTimeout("read timed out")
        return Mock(text=_GWERN_MARKDOWN, status_code=200, headers={})

    with patch("requests.get", getter), patch.object(
        dataset, "_load_outputted_items", return_value=set()
    ):
        fetched = [entry.url for entry in dataset.fetch_entries()]

    assert fetched == [url for url in dataset.items_list if "Clippy" not in url]
    assert len(fetched) == 6


def _deepmind_page(page):
    html = "".join(
        f'<div class="w-dyn-item"><div class="c_card_list__item__blog">{i}</div></div>'
        for i in range(page * 10 - 10, page * 10)
    )
    return Mock(content=f"<div>{html}</div>")


@patch("align_data.common.retry.time.sleep")
def test_deepmind_technical_items_list_retries_transient_errors(mock_sleep):
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")
    responses = [*_TRANSIENT, _deepmind_page(1), Mock(content="")]
    with patch("requests.get", side_effect=responses) as mock_get:
        assert len(dataset.items_list) == 10
    assert mock_get.call_count == 4


@patch("align_data.common.retry.time.sleep")
def test_deepmind_technical_items_list_keeps_earlier_pages_when_a_later_page_fails(
    mock_sleep, caplog
):
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")

    def getter(url, *args, **kwargs):
        page = kwargs["params"]["73df3071_page"]
        if page == 3:
            raise requests.exceptions.ReadTimeout("read timed out")
        return _deepmind_page(page)

    with patch("requests.get", getter):
        assert len(dataset.items_list) == 20

    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "bla" in errors[0] and "page 3" in errors[0]
    problems = dataset.take_problems()
    assert len(problems) == 1 and "page 3" in problems[0]


@patch("align_data.common.retry.time.sleep")
def test_deepmind_technical_items_list_raises_when_the_first_page_fails(mock_sleep):
    dataset = DeepMindTechnicalBlog(name="bla", url="http://bla.com")
    with patch("requests.get", side_effect=requests.exceptions.ReadTimeout("read timed out")):
        with pytest.raises(requests.exceptions.ReadTimeout):
            dataset.items_list


@patch("align_data.common.retry.time.sleep")
def test_blogs_run_fetches_the_blogs_after_one_whose_articles_keep_failing(mock_sleep):
    """A blog given up on after failures in a row is reported like a dead feed, and the
    blogs after it are still fetched."""
    index = "".join(f'<article><a href="/a{i}">article {i}</a></article>' for i in range(5))

    def get(url, **kwargs):
        if url in ("https://stalled.bla", "https://alive.bla"):
            return Mock(content=index)
        if "stalled.bla" in url:
            raise requests.exceptions.ReadTimeout("read timed out")
        return Mock(content=f"<article><h1>A post</h1>{SAMPLE_HTML}</article>")

    blogs = MultiDataset(
        name="blogs",
        datasets=[
            HTMLDataset(name="stalled", url="https://stalled.bla"),
            HTMLDataset(name="alive", url="https://alive.bla"),
        ],
        skipped_dataset_errors=(requests.exceptions.RequestException, InvalidFeedError),
    )
    with patch("requests.get", side_effect=get), patch.object(
        HTMLDataset, "_load_outputted_items", return_value=set()
    ):
        fetched = [article.url for article in blogs.fetch_entries()]

    assert fetched == [f"https://alive.bla/a{i}" for i in range(5)]
    with pytest.raises(RuntimeError, match="stalled: ReadTimeout"):
        blogs.finish()


# --- One dead blog must not stop the other blogs (#254) ------------------------


def test_only_the_blogs_group_continues_past_a_failing_source():
    """Blogs are independent sites, so one being down says nothing about the rest. The
    other groups keep stopping at the first error (YouTube relies on that to stop the
    run when its proxy is down)."""
    from align_data.sources.agisf import AGISF_DATASETS
    from align_data.sources.articles import ARTICLES_REGISTRY
    from align_data.sources.youtube import YOUTUBE_REGISTRY

    def multi(registry):
        return [d for d in registry if isinstance(d, MultiDataset)]

    # for the blogs: a network failure or a feed that is not a feed, nothing broader
    assert [d.skipped_dataset_errors for d in multi(BLOG_REGISTRY)] == [
        (requests.exceptions.RequestException, InvalidFeedError)
    ]
    others = multi(AGISF_DATASETS) + multi(ARTICLES_REGISTRY) + multi(YOUTUBE_REGISTRY)
    assert len(others) == 3
    assert not any(d.skipped_dataset_errors for d in others)


def test_blogs_run_stops_for_an_error_that_is_not_a_network_failure():
    """E.g. the database being down: not one traceback per blog, the run just stops."""
    blogs = _blogs_multidataset()
    with patch.object(
        AlignmentDataset, "_load_outputted_items", side_effect=RuntimeError("database is down")
    ) as load:
        with pytest.raises(RuntimeError, match="database is down"):
            list(blogs.fetch_entries())
    assert load.call_count == 1


@patch("align_data.common.retry.time.sleep")
def test_blogs_run_fetches_the_blogs_after_a_dead_feed(mock_sleep, fake_response):
    """The real failure this is for: a dead feed in the middle of the blogs list. The
    blogs after it are still fetched, and the run fails at the end naming the dead one."""
    feed = _wp_feed("Alive", "https://alive.bla/post")

    def get(url, **kwargs):
        if "dead.bla" in url:
            return fake_response(b"Not found", status=404)
        if "gone.bla" in url:
            raise requests.exceptions.ConnectionError("Name or service not known")
        if url == "https://alive.bla/rss.xml":
            return fake_response(feed)
        raise AssertionError(f"unexpected fetch of {url}")

    blogs = MultiDataset(
        name="blogs",
        datasets=[
            WordpressBlog(name="dead", url="https://dead.bla"),
            RSSDataset(name="gone", url="https://gone.bla"),
            RSSDataset(name="alive", url="https://alive.bla"),
        ],
        skipped_dataset_errors=(requests.exceptions.RequestException, InvalidFeedError),
    )
    with patch("requests.get", side_effect=get), patch.object(
        RSSDataset, "_load_outputted_items", return_value=set()
    ), patch.object(RSSDataset, "process_entry", side_effect=lambda url: Mock(source="alive", url=url)):
        fetched = [article.url for article in blogs.fetch_entries()]

    assert fetched == ["https://alive.bla/post"]
    with pytest.raises(RuntimeError) as err:
        blogs.finish()
    assert "dead: HTTPError" in str(err.value)
    assert "gone: ConnectionError" in str(err.value)
    assert "alive" not in str(err.value)


# --- The blogs report their failures instead of failing the job (review of #263) ---


@patch("align_data.common.retry.time.sleep")
def test_blogs_run_reports_failing_sources_to_the_report_file(mock_sleep, tmp_path, fake_response):
    """What the scheduled job does: a dead feed, a blog whose later page fails and a post
    that cannot be fetched all end up in the report, and the run itself passes."""
    index = '<article><a href="/a0">0</a></article><article><a href="/a1">1</a></article>'

    def get(url, **kwargs):
        if "dead.bla" in url:
            return fake_response(b"Not found", status=404)
        if url == "https://paged.bla/feed?paged=1":
            return fake_response(_wp_feed("Paged", "https://paged.bla/post-1"))
        if url == "https://paged.bla/feed?paged=2":
            return fake_response(status=503)
        if url == "https://html.bla":
            return Mock(content=index)
        if url == "https://html.bla/a0":
            raise requests.exceptions.ReadTimeout("read timed out")
        if url == "https://html.bla/a1":
            return Mock(content=f"<article><h1>A post</h1>{SAMPLE_HTML}</article>")
        raise AssertionError(f"unexpected fetch of {url}")

    blogs = MultiDataset(
        name="blogs",
        datasets=[
            WordpressBlog(name="dead", url="https://dead.bla"),
            WordpressBlog(name="paged", url="https://paged.bla"),
            HTMLDataset(name="html", url="https://html.bla"),
        ],
        skipped_dataset_errors=(requests.exceptions.RequestException, InvalidFeedError),
    )
    report = tmp_path / "failures.md"
    paged_post = Mock(source="paged", url="https://paged.bla/post-1")
    with patch("requests.get", side_effect=get), patch.object(
        AlignmentDataset, "_load_outputted_items", return_value=set()
    ), patch.object(WordpressBlog, "process_entry", return_value=paged_post):
        fetched = [article.url for article in blogs.fetch_entries()]
        with patch.object(settings, "FETCH_FAILURES_FILE", str(report)):
            blogs.finish()

    assert fetched == ["https://paged.bla/post-1", "https://html.bla/a1"]
    text = report.read_text()
    assert "- **dead**: `HTTPError: 404 error`" in text
    assert "- **paged**: `fetching page 2 failed" in text
    assert "- **html**: `could not fetch https://html.bla/a0: ReadTimeout: read timed out`" in text
