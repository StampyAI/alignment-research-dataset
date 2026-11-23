import logging
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from bs4.element import Tag
from dateutil.parser import ParserError
from tqdm import tqdm

from align_data.sources.articles.parsers import item_metadata
from align_data.common.html_dataset import HTMLDataset, RSSDataset, fetch_page

logger = logging.getLogger(__name__)


class ColdTakes(HTMLDataset):
    item_selector = "div.post-feed article"

    ignored_selectors = ["center", 'div[style*="display:flex"]', "footer"]

    def _get_published_date(self, contents):
        header = contents.select_one("article header").extract()
        date = header.find("time").get("datetime")
        return super()._get_published_date(date)


class GenerativeInk(HTMLDataset):
    item_selector = "div.post.on-list"

    def _get_published_date(self, contents):
        possible_date_elements = [
            elem for info in contents.select("div.post-info") for elem in info.children
        ]
        return self._find_date(possible_date_elements)


class CaradoMoe(RSSDataset):
    def _get_text(self, item):
        contents = item["soup"]
        meta = contents.find("p", {"class": "postmeta"})
        return self._extract_markdown(meta.find_next_sibling("div"))


class GhostBlog(RSSDataset):
    """A blog hosted on Ghost. Its RSS feed lives at /rss/ and carries the full post text."""

    @property
    def feed_url(self):
        return f"{self.url}/rss/"

    def _content_soup(self, item):
        """Leave out the cover image, which Ghost puts in the feed as a bare <img> before the post.

        Images in the post itself are wrapped (e.g. in a <figure>), so they are not affected.
        """
        soup = super()._content_soup(item)
        first = soup and next((e for e in soup.contents if str(e).strip()), None)
        if isinstance(first, Tag) and first.name == "img":
            first.extract()
        return soup


class EleutherAI(HTMLDataset):
    item_selector = "div.archive-entry"
    text_selector = "div.post-content"

    def _get_published_date(self, contents):
        try:
            date = contents.select_one("header .post-meta").text.split("·")[0].strip()
            return super()._get_published_date(date)
        except (ValueError, ParserError):
            return ""

    def extract_authors(self, article):
        return article.select_one("header .post-meta").text.split("·")[1].strip().split(", ")


class OpenAIResearch(HTMLDataset):
    item_selector = "li.group-item"
    title_selector = ".container h1"

    def _get_published_date(self, contents):
        if date := contents.select_one(".container .f-meta-2"):
            return super()._get_published_date(date.text)
        return ""

    def _get_text(self, contents):
        if paper_link := contents.select_one(
            '.container .cols-container a.ui-link:-soup-contains("Read paper")'
        ):
            return item_metadata(paper_link.get("href")).get("text")

    def extract_authors(self, article):
        author_selector = 'div:-soup-contains("Authors") + div .f-body-1'
        ack_selector = 'div:-soup-contains("Acknowledgments") + div .f-body-1'

        authors_div = article.select_one(author_selector) or article.select_one(ack_selector)
        authors = []
        if authors_div:
            authors = [
                i.split("(")[0].strip()
                for i in authors_div.select_one("p").children
                if not i.name and i.strip() 
                # i.name is non-empty if it's a tag, ie <br/> has name br 
                # but "OpenAI Research" has no name
            ]
        return authors or ["OpenAI Research"]


class DeepMindTechnicalBlog(HTMLDataset):
    item_selector = "div.w-dyn-item .c_card_list__item__blog"
    title_selector = ".c_banner__blog__card h2"
    text_selector = ".c_rich-text__cms"
    ignored_selectors = [".article-gtag-buttons"]

    @property
    def items_list(self):
        articles = []
        page = 1
        with tqdm(desc=f"Loading {self.name} pages") as pbar:
            while True:
                logger.info(f"Fetching entries from {self.url}")
                try:
                    response = fetch_page(self.url, params={"73df3071_page": page})
                except requests.exceptions.RequestException as e:
                    # If the first page fails, the blog itself is unreachable. Later on,
                    # the pages listed so far are still good: keep them.
                    if page == 1:
                        raise
                    logger.error(
                        f"{self.name}: fetching page {page} failed, keeping the "
                        f"{len(articles)} posts from earlier pages: {type(e).__name__}: {e}"
                    )
                    break
                soup = BeautifulSoup(response.content, "html.parser")
                items = soup.select(self.item_selector)
                if not items:
                    break
                articles += items

                page += 1

                # update the tqdm progress bar
                pbar.set_postfix_str(f"page {page}", refresh=True)  # Set postfix to "page X"
                pbar.update()  # Here we increment the progress bar by 1

        logger.info("Got %s pages", len(articles))
        return articles

    def _get_published_date(self, contents):
        if date := contents.select_one(".c_banner__blog__card__meta"):
            return super()._get_published_date(date.text)
        return ""

    def extract_authors(self, article):
        if div := article.select_one(
            '.c_cms_content__meta__wrapper div:-soup-contains("Authors") + div'
        ):
            return [author.strip() for author in div.text.split(",")]
        return []


class TransformerCircuits(HTMLDataset):
    item_selector = "div.toc a"
    text_selector = "h3"

    def get_item_key(self, item) -> str:
        article_url = item.get("href").split("?")[0]
        return urljoin(self.url, article_url)

    @property
    def items_list(self):
        return [i for i in super().items_list if self.get_item_key(i).startswith(self.url)]

    def _metadata(self, contents, selector):
        if meta := contents.select_one("div.d-byline"):
            return meta.select(selector)

    def _get_title(self, contents):
        title = contents.find("title")
        return title and title.text.strip()

    def _get_published_date(self, contents):
        if date := self._metadata(contents, "div.published div"):
            return super()._get_published_date(date[0].text)

    def _get_text(self, contents):
        article = contents.find("d-article") or contents.find("dt-article")
        return self._extract_markdown(article)

    def extract_authors(self, contents):
        if authors := self._metadata(contents, "span.author"):
            for a in authors:
                for sup in a.select("sup"):
                    sup.extract()
            return [a.text.strip().strip(",*") for a in authors]
        return []


class AXRPDataset(RSSDataset):
    @property
    def feed_url(self):
        return f"{self.url}/feed.xml"

    def _extract_item_url(self, item) -> str | None:
        path = item.get('link')
        if path and not path.startswith('http'):
            return self.url + path
        return path

    def extract_authors(self, item):
        if "authors" in item:
            authors = [name for a in item["authors"] if (name := (a.get("name") or "").strip())]
            if authors:
                return authors

        bits = item.get("title", "").split(" with ")
        if len(bits) > 1 and bits[-1].strip():
            return self.authors + [bits[-1].strip()]
        return self.authors
