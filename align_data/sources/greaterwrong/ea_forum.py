import json
import logging
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Dict, Iterator, List

import requests
from bs4 import BeautifulSoup
from dateutil.parser import parse
from markdownify import markdownify

from align_data.common.retry import with_retry
from align_data.sources.greaterwrong.config import get_source_config
from align_data.sources.greaterwrong.greaterwrong import GreaterWrong

logger = logging.getLogger(__name__)


def html_to_markdown(html: str) -> str:
    """Convert a post, with its formulas as LaTeX rather than as rendered characters."""
    soup = BeautifulSoup(html, "html.parser")
    for style in soup.select("style"):
        style.decompose()

    # MathJax keeps the LaTeX in a label. Markdownify would escape it, so it goes in afterwards.
    formulas = []
    for math in soup.select(".mjpage"):
        if label := math.select_one("[aria-label]"):
            math.replace_with(f"MATHFORMULA{len(formulas)}END")
            formulas.append(f"${label['aria-label']}$")

    text = markdownify(str(soup))
    for i, formula in enumerate(formulas):
        text = text.replace(f"MATHFORMULA{i}END", formula)
    return text.strip()


class ToolError(Exception):
    """The MCP server answered, but the tool call itself failed."""


def post_id(url: str) -> str:
    """The id in a post's URL. Unlike the slug after it, it stays the same if the post is renamed."""
    return url.partition("/posts/")[2].partition("/")[0]


@dataclass
class EAForum(GreaterWrong):
    """
    Fetches EA Forum posts through the forum's public MCP server.

    The forum's bot protection answers the GraphQL endpoint with a browser check, which a
    script can't pass. The MCP server is what the forum offers to automated clients (see
    https://forum.effectivealtruism.org/llms.txt), and needs no key.

    It has no vote count or modification date, so those are left empty.
    """

    COOLDOWN = 2  # the Crawl-Delay in the forum's robots.txt
    PAGE_SIZE = 20  # the most the search tool allows
    MAX_PAGES = 51  # the search tool's last page is number 50
    LOOKBACK = timedelta(days=14)
    """How far before the newest stored post to look again, for posts that were tagged or
    indexed late."""

    @with_retry(exceptions=(requests.exceptions.Timeout, requests.exceptions.ConnectionError))
    def call_tool(self, name: str, **arguments) -> Dict[str, Any]:
        url = f"{self.base_url}/mcp"
        res = requests.post(
            url,
            headers={
                "Accept": "application/json, text/event-stream",
                "MCP-Protocol-Version": "2025-06-18",
                "User-Agent": "alignment-research-dataset",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments},
            },
            timeout=30,
        )
        if res.status_code != 200:
            raise Exception(f"{url} failed with status {res.status_code}: {res.text[:200]}")

        # The answer is a server-sent event. Those are always UTF-8, but requests assumes
        # latin-1 for text without a declared charset.
        events = [
            line.removeprefix("data:")
            for line in res.content.decode("utf-8").split("\n")
            if line.startswith("data:")
        ]
        if not events:
            raise Exception(f"{url} did not return an MCP response: {res.text[:200]}")
        message = json.loads(events[-1])
        if "result" not in message:
            raise Exception(f"{url} returned an error for {name}: {message.get('error')}")

        result = message["result"]
        if result.get("isError"):
            raise ToolError(f"{name} {arguments}: {result.get('content')}")
        return result["structuredContent"]

    def list_posts(self, since: str) -> List[Dict[str, Any]]:
        """The search results for all posts on the topic since then, oldest first."""
        config = get_source_config(self.name)
        found = {}
        for page in range(self.MAX_PAGES):
            posts = self.call_tool(
                "search",
                type="posts",
                sort="newest_first",
                topicIds=[config["topic_id"]],
                includeEvents=not config["exclude_events"],
                limit=self.PAGE_SIZE,
                page=page,
            )["results"]
            if not posts and page == 0:
                raise Exception(f"{self.name}: the search for topic {config['topic_id']} is empty")

            # keyed by id, as a new post moves the others along to the next page
            found.update({post["_id"]: post for post in posts})
            if not posts or parse(posts[-1]["publishedAt"]) < parse(since):
                break
            time.sleep(self.COOLDOWN)
        else:
            # Going on would leave a gap that no later run fills, as those start from the newest post.
            raise Exception(f"{self.name}: too many posts since {since} for the search tool to list")

        recent = [post for post in found.values() if parse(post["publishedAt"]) >= parse(since)]
        return sorted(recent, key=lambda post: parse(post["publishedAt"]))

    @property
    def items_list(self) -> Iterator[Dict[str, Any]]:
        since = (parse(self.last_date_published) - self.LOOKBACK).isoformat()
        logger.info("Starting from %s", since)
        karma_threshold = get_source_config(self.name)["karma_threshold"]

        stored = {post_id(url) for url in self._outputted_items[0] if url.startswith(self.base_url)}

        # Oldest first, so that a run that is cut short can be picked up by the next one
        for result in self.list_posts(since):
            if result["_id"] in stored:
                continue

            time.sleep(self.COOLDOWN)
            try:
                post = self.as_graphql(self.call_tool("get_post", postId=result["_id"]))
            except ToolError as e:
                # Deleted posts can linger in the search. Any other error stops the run, as the
                # next one might start too late to try a skipped post again.
                if "No post found" not in str(e):
                    raise
                logger.warning("Skipping %s: %s", result["url"], e)
                continue
            # The search results have a karma too, but it can be out of date
            if post["baseScore"] >= karma_threshold and post["htmlBody"] and self.tags_ok(post):
                yield post

    @staticmethod
    def as_graphql(post: Dict[str, Any]) -> Dict[str, Any]:
        """The post in the shape of the GraphQL API, which the rest of the class works with."""
        return {
            "title": post["title"],
            "pageUrl": post["url"],
            "postedAt": post["postedAt"],
            "modifiedAt": None,
            "baseScore": post["karma"],
            "voteCount": None,
            "commentCount": post["commentCount"],
            "wordCount": None,
            "tags": post["tags"],
            "user": None,
            "coauthors": post["authors"],
            "contents": {"markdown": html_to_markdown(post["html"] or "")},
            "htmlBody": post["html"],
        }
