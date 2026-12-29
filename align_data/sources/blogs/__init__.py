import requests

from align_data.sources.blogs.wp_blog import WordpressBlog
from align_data.sources.blogs.gwern_blog import GwernBlog
from align_data.sources.blogs.blogs import (
    AXRPDataset,
    ColdTakes,
    GenerativeInk,
    CaradoMoe,
    GhostBlog,
    EleutherAI,
    OpenAIResearch,
    DeepMindTechnicalBlog,
    TransformerCircuits,
)
from align_data.sources.blogs.substack_blog import SubstackBlog
from align_data.sources.articles.parsers import MediumParser
from align_data.common.alignment_dataset import MultiDataset
from align_data.common.html_dataset import InvalidFeedError


BLOG_DATASETS = [
    AXRPDataset(name="axrp", url="https://axrp.net", authors=["AXRP"]),
    WordpressBlog(name="aiimpacts", url="https://aiimpacts.org"),
    WordpressBlog(name="aisafety.camp", url="https://aisafety.camp"),
    WordpressBlog(name="miri", url="https://intelligence.org"),
    WordpressBlog(name="jsteinhardt_blog", url="https://jsteinhardt.wordpress.com"),
    WordpressBlog(name="vkrakovna_blog", url="https://vkrakovna.wordpress.com"),
    WordpressBlog(name="yudkowsky_blog", url="https://yudkowsky.net"),
    MediumParser(
        name="deepmind_blog",
        url="https://deepmindsafetyresearch.medium.com/",
        authors=["DeepMind Safety Research"],
    ),
    GwernBlog(name="gwern_blog", url="https://www.gwern.net/", authors=["Gwern Branwen"]),
    ColdTakes(
        name="cold_takes",
        url="https://www.cold-takes.com/",
        authors=["Holden Karnofsky"],
    ),
    GenerativeInk(
        name="generative.ink",
        url="https://generative.ink/posts/",
        authors=["janus"],
    ),
    CaradoMoe(
        name="carado.moe",
        url="https://carado.moe",
        authors=["Tamsin Leake"],
    ),
    GhostBlog(
        name="heim_blog",
        url="https://blog.heim.xyz",
        authors=["Lennart Heim"],
    ),
    SubstackBlog(
        name="importai",
        url="https://importai.substack.com",
    ),
    SubstackBlog(
        name="ml_safety_newsletter",
        url="https://newsletter.mlsafety.org",
    ),
    SubstackBlog(
        name="ai_safety_newsletter",
        url="https://newsletter.safe.ai",
        authors=["Center for AI Safety"],
    ),
    SubstackBlog(
        name="transformer_news",
        url="https://www.transformernews.ai",
        authors=["Transformer"],
    ),
    SubstackBlog(
        name="ai_futures_project",
        url="https://blog.aifutures.org",
        authors=["AI Futures Project"],
    ),
    EleutherAI(name="eleuther.ai", url="https://blog.eleuther.ai/"),
    OpenAIResearch(name="openai.research", url="https://openai.com/research"),
    DeepMindTechnicalBlog(
        name="deepmind_technical_blog",
        url="https://www.deepmind.com/blog-categories/technical-blogs",
    ),
    TransformerCircuits(name="transformer-circuits", url="https://transformer-circuits.pub/"),
]


BLOG_REGISTRY = [
    # The blogs are unrelated sites: one of them being unreachable, or its feed being
    # broken, must not stop the rest.
    MultiDataset(
        name="blogs",
        datasets=BLOG_DATASETS,
        skipped_dataset_errors=(requests.exceptions.RequestException, InvalidFeedError),
    ),
]
