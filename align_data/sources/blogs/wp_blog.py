from dataclasses import dataclass
import logging

import requests
from tqdm import tqdm

from align_data.common.html_dataset import InvalidFeedError, RSSDataset, fetch_feed

logger = logging.getLogger(__name__)


@dataclass
class WordpressBlog(RSSDataset):

    @property
    def feed_url(self):
        return self.url + "/feed"

    @property
    def items_list(self):
        logger.info(f"Fetching entries from {self.feed_url}")

        self.items = {}
        page_number = 1
        prev_title = None

        with tqdm(desc=f"Loading {self.name} pages") as pbar:
            while True:
                paged_url = f"{self.feed_url}?paged={page_number}"
                logger.info(f"Fetching {paged_url}")

                try:
                    feed = fetch_feed(paged_url)
                except (requests.exceptions.RequestException, InvalidFeedError) as e:
                    # If the first page fails, the feed itself is broken.
                    if page_number == 1:
                        raise
                    # Past the last page, WordPress answers /feed?paged=N with a 404. Some
                    # sites answer with a 410 instead, or with a page that is not a feed
                    # (the homepage, the theme's "nothing found"). Those are the normal end
                    # of pagination. Anything else, a broken feed included, is a real
                    # failure, but the pages fetched so far are still good: keep them.
                    status = getattr(getattr(e, "response", None), "status_code", None)
                    if status in (404, 410):
                        logger.info(
                            f"{self.name}: page {page_number} answered {status}, "
                            "stopping pagination"
                        )
                    elif isinstance(e, InvalidFeedError) and not e.is_feed:
                        logger.info(
                            f"{self.name}: page {page_number} is not a feed ({e}), "
                            "stopping pagination"
                        )
                    else:
                        self.add_problem(
                            f"fetching page {page_number} failed, keeping the "
                            f"{len(self.items)} posts from earlier pages: {type(e).__name__}: {e}"
                        )
                    break
                title = feed.get("feed", {}).get("title")
                if not title or title == prev_title:
                    break

                prev_title = feed["feed"]["title"]
                page_number += 1

                for item in feed["entries"]:
                    self.items[item["link"]] = item

                # update the tqdm progress bar
                pbar.set_postfix_str(f"page {page_number}", refresh=True)  # Set postfix to "page X"
                pbar.update()  # Here we increment the progress bar by 1

        logger.info(f"Got {len(self.items)} pages")
        return list(self.items.keys())
