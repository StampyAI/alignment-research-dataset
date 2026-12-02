from datetime import datetime
from itertools import islice
import logging
import time
from dataclasses import dataclass, field, KW_ONLY
from pathlib import Path
from typing import Iterable, List, Optional, Set, Tuple, Type, Generator
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import joinedload

import pytz
from sqlalchemy import select, Select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import joinedload, Session
import jsonlines
from dateutil.parser import parse, ParserError
from tqdm import tqdm

from align_data import settings
from align_data.db.models import Article, Summary
from align_data.db.session import make_session
from align_data.common.formatters import normalize_url, article_dict

logger = logging.getLogger(__name__)


# GitHub rejects an issue body over 65,536 characters. The report stays well under that,
# which leaves room for what the workflow adds to it.
REPORT_MAX_LENGTH = 60_000
REPORT_MAX_PROBLEMS_PER_SOURCE = 10


def failure_report(name: str, failed: List[Tuple[str, str]], partial: List[Tuple[str, str]]) -> str:
    """The Markdown body of the standing issue about the sources `name` could not fetch.

    `failed` and `partial` are (source, what went wrong) pairs: the sources that were not
    fetched at all, and the ones that were fetched except for some posts. Empty when both
    are, which is how a clean run is told apart.

    A source gets `REPORT_MAX_PROBLEMS_PER_SOURCE` lines and then a count of the rest, and
    the whole report is cut to `REPORT_MAX_LENGTH`: a body too long for an issue would be
    rejected, and the issue would be left with the previous run's content.
    """
    if not failed and not partial:
        return ""

    def section(title, items):
        if not items:
            return []
        by_source = {}
        for source, problem in items:
            by_source.setdefault(source, []).append(problem)
        # each line with the number of problems it stands for
        lines = [("", 0), (f"### {title} ({len(by_source)})", 0), ("", 0)]
        for source, problems in by_source.items():
            shown = problems[:REPORT_MAX_PROBLEMS_PER_SOURCE]
            lines += [(f"- **{source}**: {_inert(problem)}", 1) for problem in shown]
            if rest := len(problems) - len(shown):
                lines.append((f"- **{source}**: …and {rest} more", rest))
        return lines

    lines = [
        (
            f"The last `{name}` fetch could not get everything. The fetch job rewrites this "
            "issue on every run and closes it after a run without failures.",
            0,
        ),
        *section("Sources that could not be fetched", failed),
        *section("Sources fetched only in part", partial),
    ]
    return "\n".join(_fit(lines, REPORT_MAX_LENGTH)) + "\n"


def _fit(lines: List[Tuple[str, int]], limit: int) -> List[str]:
    """The text of `lines` if it fits in `limit` characters once joined, otherwise as many
    whole lines from the start as fit, followed by a count of the problems left out. Each
    line comes with the number of problems it stands for."""
    if sum(len(text) + 1 for text, _ in lines) <= limit:
        return [text for text, _ in lines]

    room = limit - 100  # for the closing line
    kept, length = [], 0
    for text, count in lines:
        if length + len(text) + 1 > room:
            break
        kept.append((text, count))
        length += len(text) + 1
    # don't end on a heading with nothing under it
    while len(kept) > 1 and not kept[-1][1]:
        kept.pop()
    left_out = sum(count for _, count in lines) - sum(count for _, count in kept)
    return [text for text, _ in kept] + [
        "",
        f"…and {left_out} more problems left out to fit in an issue.",
    ]


def _inert(text: str, limit: int = 500) -> str:
    """`text` as one line of inline code, so that an error message (which can quote a
    remote server) cannot add markup, break out of its list item or mention anyone."""
    text = " ".join(str(text).split()).replace("`", "'")
    if len(text) > limit:
        text = text[:limit] + "…"
    return f"`{text}`"


@dataclass
class AlignmentDataset:
    """The base dataset class."""

    name: str
    """The name of the dataset."""

    _: KW_ONLY

    data_path: Path = Path(__file__).parent / "../../data/"
    """The path where data can be found. Usually a folder."""

    # Derived paths
    raw_data_path: Path = field(init=False)
    files_path: Path = field(init=False)

    # Internal housekeeping variables
    _outputted_items: Set[str] = field(default_factory=set, init=False)
    """A set of the ids of all previously processed items."""

    _problems: List[str] = field(default_factory=list, init=False, repr=False)
    """What went wrong in the current fetch without stopping it, for the end of the run."""

    done_key = "id"
    """The key of the entry to use as the id when checking if already processed."""

    COOLDOWN = 0
    """An optional cool down between processing entries."""

    lazy_eval = False
    """Whether to lazy fetch items. This is nice in that it will start processing, but messes up the progress bar."""

    batch_size = 20
    """The number of items to collect before flushing to the database."""

    skipped_item_errors = ()
    """The exceptions for which `fetch_entries` skips the item that raised and carries on with
    the next one, instead of stopping. None by default: an error stops the fetch."""

    max_item_failures_in_a_row = 3
    """How many items in a row may be skipped that way before the fetch is stopped after all,
    by re-raising the last error. A run of failures means the whole source is in trouble, and
    each one can take a full set of retries and timeouts."""

    def __post_init__(self):
        self.data_path = self.data_path.resolve()

        self.raw_data_path = self.data_path / "raw"
        self.files_path = self.raw_data_path / self.name

    def __str__(self) -> str:
        return self.name

    def make_data_entry(self, data, **kwargs) -> Article:
        data = article_dict(data, **kwargs)
        summaries = data.pop("summaries", [])
        # If summaries ended up inside meta (article_dict buckets non-main fields)
        # pull them out so they become Summary rows rather than meta baggage.
        if not summaries and isinstance(data.get("meta"), dict):
            summaries = data["meta"].pop("summaries", [])
        article = Article(**data)
        article.summaries += [
            Summary(text=summary, source=self.name) for summary in summaries
        ]
        return article

    def to_jsonl(
        self, out_path: Path | None = None, filename: str | None = None
    ) -> Path:
        out_path = out_path or self.data_path
        filename = filename or f"{self.name}.jsonl"
        filepath = out_path / filename

        with jsonlines.open(filepath, "w") as jsonl_writer:
            for article in self.read_entries():
                jsonl_writer.write(article.to_dict())
        return filepath.resolve()

    @property
    def _query_items(self) -> Select[Tuple[Article]]:
        return select(Article).where(Article.source == self.name)

    def read_entries(self, sort_by=None) -> Iterable[Article]:
        """Iterate through all the saved entries."""
        with make_session() as session:
            query = self._query_items.options(joinedload(Article.summaries))
            if sort_by is not None:
                query = query.order_by(sort_by)

            result = session.scalars(query)
            for article in result.unique():  # removes duplicates
                yield article

    def _add_batch(self, session: Session, batch: tuple):
        session.add_all(batch)

    def add_entries(self, entries):
        def is_duplicate_error(err: IntegrityError) -> bool:
            msg = str(getattr(err, "orig", "")) or str(err)
            return "Duplicate entry" in msg or "UNIQUE constraint failed" in msg

        def commit(allow_duplicates=False, entry=None) -> bool:
            try:
                session.commit()
                return True
            except IntegrityError as err:
                session.rollback()
                if is_duplicate_error(err):
                    if allow_duplicates:
                        logger.debug(
                            "Duplicate entry skipped for %s: %s", self.name, entry
                        )
                        return False
                    logger.error(
                        "Duplicate entry encountered for %s: %s", self.name, entry
                    )
                    raise
                logger.error(
                    "Integrity error writing %s entry %s: %s", self.name, entry, err
                )
                raise

        items = iter(entries)
        while batch := tuple(islice(items, self.batch_size)):
            logger.info(f"Adding batch of {len(batch)} entries to {self.name}")
            with make_session() as session:
                self._add_batch(session, batch)
                # there might be duplicates in the batch, so if they cause
                # an exception, try to commit them one by one
                if not commit(allow_duplicates=True):
                    for entry in batch:
                        session.add(entry)
                        commit(allow_duplicates=True, entry=entry)
                logger.info(f"Committed batch of {len(batch)} entries to {self.name}")

    def setup(self):
        self._outputted_items = self._load_outputted_items()

    @property
    def items_list(self) -> Iterable:
        """Returns a collection of items to be processed."""
        return []

    def get_item_key(self, item) -> str:
        """Get the identifier of the given `item` so it can be checked to see whether it's been output.

        The default assumption is that the `item` is a Path to a file.
        """
        return item.name

    def _normalize_urls(self, urls: Iterable[str]) -> Set[str]:
        return {normalize_url(url) for url in urls}

    def _load_outputted_items(self) -> Set[str]:
        """
        Loads the outputted items from the database and returns them as a set.

        if the done_key is not an attribute of Article, it will try to load it from the meta field.
        """
        with make_session() as session:
            items = set()
            if hasattr(Article, self.done_key):
                # This doesn't filter by self.name. The good thing about that is that it should handle a lot more
                # duplicates. The bad thing is that this could potentially return a massive amount of data if there
                # are lots of items.
                items = set(
                    session.scalars(select(getattr(Article, self.done_key))).all()
                )
            # TODO: Properly handle this - it should create a proper SQL JSON select
            else:
                items = {
                    item.get(self.done_key)
                    for item in session.scalars(select(Article.meta)).all()
                }
            return self._normalize_urls(items)

    def not_processed(self, item) -> bool:
        # NOTE: `self._outputted_items` reads in all items. Which could potentially be a lot. If this starts to
        # cause problems (e.g. massive RAM usage, big slow downs) then it will have to be switched around, so that
        # this function runs a query to check if the item is in the database rather than first getting all done_keys.
        # If it get's to that level, consider batching it somehow
        return normalize_url(self.get_item_key(item)) not in self._outputted_items

    def unprocessed_items(self, items=None) -> list | filter:
        """Return a list of all items to be processed.

        This will automatically remove any items that have already been processed,
        based on the contents of the output file.
        """
        self.setup()
        items = items or self.items_list

        items_to_process = filter(self.not_processed, items)
        logger.info(f"Outputted items: {len(self._outputted_items)}")
        logger.info("Found items to process")

        if isinstance(items, list):
            logger.info(f"Found {len(items)} items to process")
            items_to_process = list(items_to_process)
            logger.info(f"Items: {len(items_to_process)}")

        # greedily fetch all items if not lazy eval. This makes the progress bar look nice
        if not self.lazy_eval:
            logger.info(f"Fetching all items for {self.name}")
            return list(items_to_process)
        logger.info(f"Not fetching all items for {self.name}")

        return items_to_process

    def fetch_entries(self) -> Generator[Article, None, None]:
        """Get all entries to be written to the file."""
        # This object can outlive a run (the registries are module-level), so start afresh.
        self._problems = []
        failures_in_a_row = 0
        for item in tqdm(self.unprocessed_items(), desc=f"Processing {self.name}"):
            try:
                entry = self.process_entry(item)
            except self.skipped_item_errors as e:
                # The item is not stored, so the next run will try it again.
                failures_in_a_row += 1
                key = self.get_item_key(item)
                self.add_problem(f"could not fetch {key}: {type(e).__name__}: {e}")
                if failures_in_a_row >= self.max_item_failures_in_a_row:
                    logger.error(
                        f"{self.name}: {failures_in_a_row} items failed in a row, giving up"
                    )
                    raise
                continue
            failures_in_a_row = 0

            if not entry:
                logger.info(f"Skipping {item} because it's not valid")
                continue

            try:
                entry.verify_id_fields()
            except AssertionError as e:
                logger.error(e)
                continue

            logger.debug(f"Yielding {item} from {self.name}")
            yield entry

            if self.COOLDOWN:
                time.sleep(self.COOLDOWN)

    def process_entry(self, entry) -> Article | None:
        """Process a single entry."""
        raise NotImplementedError

    def add_problem(self, problem: str):
        """Record something that went wrong in this fetch without stopping it, e.g. a post
        that was skipped. Correct or loud: it is logged now and reported when the run ends."""
        logger.error(f"{self.name}: {problem}")
        self._problems.append(problem)

    def take_problems(self) -> List[str]:
        """Hand over the recorded problems to a caller that will report them itself."""
        problems, self._problems = self._problems, []
        return problems

    def finish(self):
        """Called after a fetch has been written. Raise to fail the run."""
        if problems := self.take_problems():
            raise RuntimeError("; ".join(f"{self.name}: {problem}" for problem in problems))

    @staticmethod
    def _format_datetime(date: datetime) -> str:
        return date.strftime("%Y-%m-%dT%H:%M:%SZ")

    @staticmethod
    def _get_published_date(date) -> datetime | None:
        try:
            # Totally ignore any timezone info, forcing everything to UTC
            return parse(str(date)).replace(tzinfo=pytz.UTC)
        except ParserError:
            pass
        return None


class SummaryDataset(AlignmentDataset):
    def unprocessed_items(self, items=None) -> Iterable:
        # This breaks the possible lazy loading of the items. Should be fine...
        items = list(super().unprocessed_items(items))

        urls = map(self.get_item_key, items)
        with make_session() as session:
            articles = (
                session.query(Article)
                .options(joinedload(Article.summaries))
                .filter(Article.url.in_(urls))
            )
            self.articles = {a.url: a for a in articles if a.url}

        return items

    def _load_outputted_items(self) -> Set[str]:
        """Load the output file (if it exists) in order to know which items have already been output."""
        with make_session() as session:
            return set(
                session.scalars(
                    select(Article.url)
                    .join(Article.summaries)
                    .filter(Summary.source == self.name)
                )
            )

    def _add_batch(self, session: Session, batch: tuple):
        def merge(item):
            if prev := self.articles.get(item.url):
                return session.merge(item.update(prev))
            return item

        session.add_all(map(merge, batch))


@dataclass
class MultiDataset(AlignmentDataset):
    datasets: List[AlignmentDataset]

    skipped_dataset_errors: Tuple[Type[Exception], ...] = ()
    """The exceptions for which a sub-dataset that raises while fetching is skipped, so that
    the ones after it still run. The run is then failed at the end, by `finish()`. Meant for
    groups of unrelated sites, where one being down says nothing about the others: list the
    errors that are about one site (it is unreachable, its feed is broken), not ones that
    would hit every sub-dataset alike. Empty by default: the first error stops the run."""

    _fetch_errors: List[Tuple[str, str]] = field(default_factory=list, init=False, repr=False)
    """The sub-datasets skipped in the current fetch and why, for `finish()` to report."""

    @property
    def names(self):
        return [dataset.name for dataset in self.datasets]

    @property
    def items_list(self) -> Iterable:
        """Returns a collection of items to be processed."""
        return (
            (item, dataset) for dataset in self.datasets for item in dataset.items_list
        )

    def setup(self):
        for dataset in self.datasets:
            dataset.setup()

    def get_item_key(self, entry) -> str | None:
        item, dataset = entry
        return dataset.get_item_key(item)

    def process_entry(self, entry) -> Optional[Article]:
        item, dataset = entry
        article = dataset.process_entry(item)
        article.add_meta("initial_source", article.source)
        article.source = self.name

    def finish(self):
        """Report what could not be fetched, and fail the run unless that was reported.

        A group that carries on past a failing source writes its fetch failures to
        `settings.FETCH_FAILURES_FILE` when that is set, for the fetch workflow to turn
        into a standing issue, and does not fail the run for them: a source that stays
        dead would otherwise turn every run red until red means nothing. The file is
        written after a clean run too, empty, so that "nothing failed" can be told from
        "never got this far". In every other case the failures fail the run.
        """
        failed = list(self._fetch_errors)
        failed_names = {name for name, _ in failed}
        partial, errors = [], []
        for dataset in self.datasets:
            problems = dataset.take_problems()
            if dataset.name not in failed_names:
                partial += [(dataset.name, problem) for problem in problems]
            try:
                dataset.finish()
            except Exception as e:
                errors.append(str(e))

        if self.skipped_dataset_errors and settings.FETCH_FAILURES_FILE:
            report = failure_report(self.name, failed, partial)
            Path(settings.FETCH_FAILURES_FILE).write_text(report, encoding="utf-8")
            if report:
                logger.error(
                    f"{self.name}: {len(failed)} sources failed and {len(partial)} other "
                    f"problems, written to {settings.FETCH_FAILURES_FILE}"
                )
        else:
            errors = [f"{source}: {problem}" for source, problem in failed + partial] + errors
        if errors:
            raise RuntimeError("; ".join(errors))

    def fetch_entries(self):
        # This object outlives a run (the registries are module-level), so start afresh.
        self._fetch_errors = []
        for dataset in self.datasets:
            try:
                for article in dataset.fetch_entries():
                    if article.source != self.name:
                        article.add_meta("initial_source", article.source)
                        article.source = self.name
                    logger.info(f"Yielding article from {article.source}")
                    yield article
            except self.skipped_dataset_errors as e:
                # Correct or loud: carry on with the other sub-datasets, and let
                # finish() report this one so it doesn't go unnoticed.
                logger.exception(f"{self.name}: fetching {dataset.name} failed, skipping it")
                self._fetch_errors.append((dataset.name, f"{type(e).__name__}: {e}"))
