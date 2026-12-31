import json
from datetime import datetime
from unittest.mock import Mock, patch

import pytest
import requests

from align_data.sources.greaterwrong import GREATERWRONG_REGISTRY
from align_data.sources.greaterwrong.ea_forum import EAForum, ToolError, html_to_markdown

FORUM = "https://forum.invalid"
AI_SAFETY = {"_id": "topic", "name": "AI safety"}


def response(message, status=200):
    content = f"event: message\ndata: {json.dumps(message, ensure_ascii=False)}\n\n".encode()
    return Mock(status_code=status, content=content, text=content.decode("latin-1"))


def tool_result(content):
    return response({"jsonrpc": "2.0", "id": 1, "result": {"structuredContent": content}})


def tool_error(text):
    result = {"isError": True, "content": [{"type": "text", "text": text}]}
    return response({"jsonrpc": "2.0", "id": 1, "result": result})


def make_post(id_, date, **kwargs):
    return {
        "_id": id_,
        "title": f"Post {id_}",
        "url": f"{FORUM}/posts/{id_}/slug",
        "authors": [{"displayName": "mr Blobby"}, {"displayName": "johnny"}],
        "postedAt": f"{date}T12:00:00.000Z",
        "karma": 10,
        "commentCount": 3,
        "tags": [AI_SAFETY],
        "html": "<p>bla “bla”</p>",
        **kwargs,
    }


class FakeForum:
    """Answers like the forum's MCP server, for the given posts."""

    def __init__(self, posts, deleted=(), broken=()):
        self.posts = {post["_id"]: post for post in posts}
        self.deleted = deleted
        self.broken = broken
        self.calls = []

    def __call__(self, url, json, **kwargs):
        name, args = json["params"]["name"], json["params"]["arguments"]
        self.calls.append((name, args))
        if name == "get_post":
            if args["postId"] in self.deleted:
                return tool_error(f"No post found with _id {args['postId']}")
            if args["postId"] in self.broken:
                return tool_error("Something went wrong")
            return tool_result(self.posts[args["postId"]])

        posts = sorted(self.posts.values(), key=lambda post: post["postedAt"], reverse=True)
        start = args["page"] * args["limit"]
        return tool_result(
            {
                "results": [
                    {
                        "_id": post["_id"],
                        "url": post["url"],
                        "publishedAt": post["postedAt"],
                        "baseScore": post["karma"],
                    }
                    for post in posts[start : start + args["limit"]]
                ]
            }
        )

    @property
    def fetched(self):
        return [args["postId"] for name, args in self.calls if name == "get_post"]


@pytest.fixture
def dataset():
    dataset = EAForum(name="eaforum", base_url=FORUM, start_year=2011, min_karma=1, af=False)
    dataset.allowed_tags = {"AI safety"}
    dataset._outputted_items = (set(), set())
    with patch("time.sleep"), patch.object(EAForum, "last_date_published", "2026-10-24T00:00:00Z"):
        yield dataset


def fetch(dataset, forum):
    with patch("requests.post", side_effect=forum):
        return list(dataset.items_list)


def test_eaforum_is_registered():
    dataset = next(d for d in GREATERWRONG_REGISTRY if d.name == "eaforum")
    assert isinstance(dataset, EAForum)


def test_items_list_goes_through_the_pages_oldest_first(dataset):
    posts = [make_post(f"p{day}{i}", f"2026-11-{day}") for day in range(10, 30) for i in "ab"]
    forum = FakeForum(posts + [make_post("old", "2026-10-01")])

    items = fetch(dataset, forum)

    dates = [item["postedAt"] for item in items]
    assert len(items) == 40
    assert dates == sorted(dates)
    assert "old" not in forum.fetched


def test_items_list_looks_back_before_the_newest_stored_post(dataset):
    dataset._outputted_items = ({f"{FORUM}/posts/stored/slug"}, set())
    forum = FakeForum([make_post("late", "2026-10-15"), make_post("stored", "2026-10-23")])
    fetch(dataset, forum)
    assert forum.fetched == ["late"]


def test_items_list_recognises_a_renamed_post(dataset):
    dataset._outputted_items = ({f"{FORUM}/posts/renamed/old-slug"}, set())
    forum = FakeForum([make_post("renamed", "2026-10-23"), make_post("new", "2026-11-01")])
    fetch(dataset, forum)
    assert forum.fetched == ["new"]


def test_items_list_filters_posts(dataset):
    forum = FakeForum(
        [
            make_post("good", "2026-11-01"),
            make_post("downvoted", "2026-11-02", karma=0),
            make_post("untagged", "2026-11-03", tags=[{"name": "Philosophy"}]),
            make_post("empty", "2026-11-04", html=""),
        ]
    )
    assert [item["title"] for item in fetch(dataset, forum)] == ["Post good"]


def test_items_list_skips_a_deleted_post(dataset):
    posts = [make_post("gone", "2026-11-01"), make_post("good", "2026-11-02")]
    items = fetch(dataset, FakeForum(posts, deleted={"gone"}))
    assert [item["title"] for item in items] == ["Post good"]
    dataset.finish()  # does not fail the run


def test_items_list_stops_at_a_post_it_cannot_fetch(dataset):
    posts = [make_post("broken", "2026-11-01"), make_post("good", "2026-11-02")]
    forum = FakeForum(posts, broken={"broken"})
    with pytest.raises(ToolError, match="Something went wrong"):
        fetch(dataset, forum)
    assert forum.fetched == ["broken"]


def test_items_list_raises_when_the_topic_is_empty(dataset):
    with pytest.raises(Exception, match="is empty"):
        fetch(dataset, FakeForum([]))


def test_items_list_raises_rather_than_leave_a_gap(dataset):
    dataset.MAX_PAGES = 2
    forum = FakeForum([make_post(f"p{i}", "2026-11-01") for i in range(50)])
    with pytest.raises(Exception, match="too many posts"):
        fetch(dataset, forum)
    assert not forum.fetched


def test_process_entry(dataset):
    [item] = fetch(dataset, FakeForum([make_post("good", "2026-11-01")]))
    article = dataset.process_entry(item)
    assert article.date_published.replace(tzinfo=None) == datetime(2026, 11, 1, 12)
    assert article.to_dict() == {
        "authors": ["mr Blobby", "johnny"],
        "comment_count": 3,
        "date_published": "2026-11-01T12:00:00Z",
        "id": None,
        "karma": 10,
        "source": "eaforum",
        "source_type": "GreaterWrong",
        "summaries": [],
        "tags": ["AI safety"],
        "text": "bla “bla”",
        "title": "Post good",
        "url": f"{FORUM}/posts/good/slug",
    }


def test_html_to_markdown_keeps_formulas_as_latex():
    html = """<p>So <span class="math-tex"><span class="mjpage"><span class="mjx-chtml">
        <span class="mjx-math" aria-label="\\theta_0 * \\alpha_1"><span aria-hidden="true">θ0∗α1</span></span>
        </span></span></span> is <b>it</b><style>.mjx-chtml {display: inline-block}</style></p>"""
    assert html_to_markdown(html) == r"So $\theta_0 * \alpha_1$ is **it**"


def test_call_tool_retries_transient_errors(dataset):
    answers = [requests.exceptions.ReadTimeout("slow"), tool_result({"results": []})]
    with patch("requests.post", side_effect=answers) as post:
        assert dataset.call_tool("search") == {"results": []}
    assert post.call_count == 2


@pytest.mark.parametrize(
    "answer, error, message",
    (
        (response({}, status=429), Exception, "status 429"),
        (Mock(status_code=200, content=b"<html>", text="<html>"), Exception, "MCP response"),
        (response({"error": {"message": "bad request"}}), Exception, "bad request"),
        (tool_error("No post found"), ToolError, "No post found"),
    ),
)
def test_call_tool_fails_fast_on_other_errors(dataset, answer, error, message):
    with patch("requests.post", return_value=answer) as post:
        with pytest.raises(error, match=message):
            dataset.call_tool("get_post", postId="bla")
    assert post.call_count == 1
