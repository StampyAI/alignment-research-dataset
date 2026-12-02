import re

import pytest
from align_data.db.models import Article
import jsonlines
from unittest.mock import patch
from datetime import datetime
from dataclasses import dataclass
from pathlib import Path
from typing import List
from align_data import settings
from align_data.common.alignment_dataset import AlignmentDataset, MultiDataset, failure_report


@pytest.fixture
def data_entries():
    dataset = AlignmentDataset(name="blaa")
    entries = [
        dataset.make_data_entry(
            {
                "text": f"line {i}",
                "date_published": f"day {i}",
                "source": f"source {i}",
                "title": str(i),
                "url": f"http://bla.bla.bla?page={i}",
            }
        )
        for i in range(5)
    ]
    for entry in entries:
        Article.before_write(None, None, entry)
    return entries


@pytest.fixture
def dataset():
    return AlignmentDataset(name="blaa")


def test_data_entry_default_fields():
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry({})

    assert entry.to_dict() == {
        "date_published": None,
        "source": None,
        "source_type": None,
        "title": None,
        "url": None,
        "id": None,
        "text": None,
        "summaries": [],
        "authors": [],
    }


def test_data_entry_id_from_urls_and_title():
    data = {
        "key1": 12,
        "key2": 312,
        "url": "www.arbital.org",
        "title": "once upon a time",
    }
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry(data)
    Article.before_write(None, None, entry)
    assert entry.to_dict() == dict(
        {
            "date_published": None,
            "id": "761edb1a245f56b2ece52d652658b8eb",
            "source": None,
            "source_type": None,
            "text": None,
            "summaries": [],
            "authors": [],
        },
        **data,
    )


@pytest.mark.parametrize(
    "item, error",
    (
        (
            {
                "key1": 12,
                "key2": 312,
                "title": "wikipedia goes to war on porcupines",
                "url": "asd",
            },
            "missing fields: date_published, source, text",
        ),
        (
            {
                "key1": 12,
                "key2": 312,
                "url": "www.wikipedia.org",
                "text": "asdasd",
                "title": "asdasd",
            },
            "missing fields: date_published, source",
        ),
        (
            {
                "key1": 12,
                "key2": 312,
                "url": "www.wikipedia.org",
                "title": "bla",
                "source": "dwe",
                "date_published": "dwe",
            },
            "missing fields: text",
        ),
        (
            {
                "key1": 12,
                "key2": 312,
                "url": "www.wikipedia.org",
                "title": "bla",
                "text": "asdasd",
                "date_published": "dwe",
            },
            "missing fields: source",
        ),
        (
            {
                "key1": 12,
                "key2": 312,
                "url": "www.wikipedia.org",
                "title": "bla",
                "text": "asdasd",
                "source": "dwe",
            },
            "missing fields: date_published",
        ),
    ),
)
def test_data_entry_missing(item, error):
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry(item)
    Article.before_write(None, None, entry)
    assert entry.status == "Missing fields"
    assert entry.comments == error


def test_data_entry_verify_id_passes():
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry(
        {
            "source": "arbital",
            "text": "once upon a time",
            "url": "www.arbital.org",
            "title": "once upon a time",
            "id": "761edb1a245f56b2ece52d652658b8eb",
        }
    )
    entry.verify_id()


def test_data_entry_verify_id_fails():
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry(
        {
            "url": "www.arbital.org",
            "title": "once upon a time",
            "id": "f2b4e02fc1dd8ae43845e4f930f2d84f",
        }
    )
    expected = "Entry id f2b4e02fc1dd8ae43845e4f930f2d84f does not match id from id_fields: 761edb1a245f56b2ece52d652658b8eb"
    with pytest.raises(AssertionError, match=expected):
        entry.verify_id()

def test_generate_id_string():
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry(
        {
            "url": "www.arbital.org",
            "title": "once upon a time",
            "id": "f2b4e02fc1dd8ae43845e4f930f2d84f",
        }
    )
    assert entry.generate_id_string() == b"wwwarbitalorg"


@pytest.mark.parametrize(
    "data, error",
    (
        ({"id": "123"}, "Entry is missing the following fields: \\['url'\\]"),
        (
            {"id": "123", "url": None},
            "Entry is missing the following fields: \\['url'\\]",
        ),
        (
            {"id": "123", "url": "", "title": ""},
            "Entry is missing the following fields: \\['url'\\]",
        ),
    ),
)
def test_data_entry_verify_fields_fails(data, error):
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry(data)
    with pytest.raises(AssertionError, match=error):
        entry.verify_id_fields()


def test_data_entry_id_fields():
    dataset = AlignmentDataset(name="blaa")
    entry = dataset.make_data_entry(
        {"url": "https://www.google.ca/once_upon_a_time", "title": "bla"}
    )

    Article.before_write(None, None, entry)
    assert entry.id


def test_data_entry_different_id_from_different_url():
    dataset = AlignmentDataset(name="blaa")
    entry1 = dataset.make_data_entry({"url": " https://aisafety.info?state=6478"})
    entry2 = dataset.make_data_entry(
        {
            "source": "arbital",
            "text": "once upon a time",
            "url": " https://aisafety.info?state=6479",
        }
    )
    assert entry1.generate_id_string() != entry2.generate_id_string()


@pytest.fixture
def numbers_dataset():
    """Make a dataset that raises its items to the power of 2."""

    @dataclass
    class NumbersDataset(AlignmentDataset):
        nums: List[int]
        done_key = "number"

        @property
        def items_list(self):
            return self.nums

        def get_item_key(self, item) -> str:
            return str(item)

        def process_entry(self, item):
            return self.make_data_entry(
                {
                    "text": f"line {item}",
                    "date_published": f"day {item}",
                    "source": f"source {item}",
                    "title": str(item),
                    "url": f"http://bla.bla.bla?page={item}",
                    "number": item,
                    "value": item**2,
                    "authors": [],
                }
            )

    return NumbersDataset(name="numbers", nums=list(range(10)))


def test_unprocessed_items_fresh(numbers_dataset):
    """Getting the unprocessed items from a dataset that hasn't written anything should get all items."""
    seen = set()
    with patch.object(numbers_dataset, "_load_outputted_items", return_value=seen):
        assert list(numbers_dataset.unprocessed_items()) == list(range(10))


def test_unprocessed_items_all_done(numbers_dataset):
    """Getting the unprocessed items from a dataset that has already processed everything should return an empty list."""
    seen = set(str(i) for i in range(0, 10))
    with patch.object(numbers_dataset, "_load_outputted_items", return_value=seen):
        assert list(numbers_dataset.unprocessed_items()) == []


def test_unprocessed_items_some_done(numbers_dataset):
    """Getting the uprocessed items from a dataset that has partially completed should return the items that haven't been processed."""
    seen = set(str(i) for i in range(0, 10, 2))
    with patch.object(numbers_dataset, "_load_outputted_items", return_value=seen):
        assert list(numbers_dataset.unprocessed_items()) == list(range(1, 10, 2))


def test_fetch_entries(numbers_dataset):
    assert [i.meta["value"] for i in numbers_dataset.fetch_entries()] == [i**2 for i in range(10)]


def test_format_datatime(dataset):
    assert dataset._format_datetime(datetime(2022, 1, 1, 12, 23, 43)) == "2022-01-01T12:23:43Z"


def test_format_datatime_ignore_timezone(dataset):
    dt = datetime.fromisoformat("2022-01-01T00:00:00+04:00")
    assert dataset._format_datetime(dt) == "2022-01-01T00:00:00Z"


# --- MultiDataset: one failing sub-dataset must not stop the others (#254) -----
#
# A MultiDataset runs its sub-datasets one after another. With `skipped_dataset_errors`
# a sub-dataset that raises one of those is skipped, the ones after it still run, and the run
# is failed at the end by `finish()` so the failure is not silent. Without it (the
# default) the first error still stops the run straight away, as before.


@dataclass
class _GroupedDataset(AlignmentDataset):
    """A sub-dataset yielding one article per number, failing where it is told to."""

    nums: List[int]
    fail_listing: bool = False  # raise while listing items, like a dead feed
    fail_on: int | None = None  # raise while processing this item
    finish_error: str | None = None
    finished: bool = False
    done_key = "number"

    @property
    def items_list(self):
        if self.fail_listing:
            raise ConnectionError(f"{self.name} is unreachable")
        return self.nums

    def get_item_key(self, item) -> str:
        return str(item)

    def _load_outputted_items(self):
        return set()

    def process_entry(self, item):
        if item == self.fail_on:
            raise ValueError(f"cannot process {item}")
        return self.make_data_entry(
            {
                "text": f"line {item}",
                "source": self.name,
                "title": str(item),
                "url": f"http://{self.name}.bla?page={item}",
                "number": item,
                "authors": [],
            }
        )

    def finish(self):
        self.finished = True
        if self.finish_error:
            raise RuntimeError(self.finish_error)


# what the groups in these tests skip a sub-dataset for; the blogs skip for network errors
_SKIPPED = (ConnectionError, ValueError)


def _group(*datasets, **kwargs):
    return MultiDataset(name="group", datasets=list(datasets), **kwargs)


def _numbers(articles):
    return [a.meta["number"] for a in articles]


def test_multidataset_continues_past_a_sub_dataset_that_cannot_list_its_items():
    group = _group(
        _GroupedDataset(name="first", nums=[1, 2]),
        _GroupedDataset(name="dead", nums=[3, 4], fail_listing=True),
        _GroupedDataset(name="last", nums=[5, 6]),
        skipped_dataset_errors=_SKIPPED,
    )
    articles = list(group.fetch_entries())
    assert _numbers(articles) == [1, 2, 5, 6]
    # the healthy ones are stored the same way as in a run without failures
    assert {a.source for a in articles} == {"group"}
    assert [a.meta["initial_source"] for a in articles] == ["first", "first", "last", "last"]


def test_multidataset_keeps_what_a_sub_dataset_yielded_before_it_failed():
    group = _group(
        _GroupedDataset(name="first", nums=[1, 2]),
        _GroupedDataset(name="flaky", nums=[3, 4, 5], fail_on=4),
        _GroupedDataset(name="last", nums=[6]),
        skipped_dataset_errors=_SKIPPED,
    )
    assert _numbers(group.fetch_entries()) == [1, 2, 3, 6]


def test_multidataset_finish_fails_the_run_naming_what_failed_to_fetch():
    datasets = [
        _GroupedDataset(name="first", nums=[1]),
        _GroupedDataset(name="dead", nums=[2], fail_listing=True),
        _GroupedDataset(name="flaky", nums=[3], fail_on=3),
        _GroupedDataset(name="last", nums=[4]),
    ]
    group = _group(*datasets, skipped_dataset_errors=_SKIPPED)
    list(group.fetch_entries())
    with pytest.raises(RuntimeError) as err:
        group.finish()
    message = str(err.value)
    assert "dead: ConnectionError: dead is unreachable" in message
    assert "flaky: ValueError: cannot process 3" in message
    assert "first" not in message and "last" not in message
    # every sub-dataset still gets its own finish()
    assert all(d.finished for d in datasets)


def test_multidataset_finish_reports_fetch_and_finish_failures_together():
    group = _group(
        _GroupedDataset(name="dead", nums=[1], fail_listing=True),
        _GroupedDataset(name="last", nums=[2], finish_error="last: too many failed"),
        skipped_dataset_errors=_SKIPPED,
    )
    list(group.fetch_entries())
    with pytest.raises(RuntimeError, match="dead is unreachable.*last: too many failed"):
        group.finish()


def test_multidataset_finish_passes_when_nothing_failed():
    group = _group(
        _GroupedDataset(name="first", nums=[1]),
        _GroupedDataset(name="last", nums=[2]),
        skipped_dataset_errors=_SKIPPED,
    )
    assert _numbers(group.fetch_entries()) == [1, 2]
    group.finish()


def test_multidataset_logs_the_failure_when_it_happens(caplog):
    group = _group(
        _GroupedDataset(name="dead", nums=[1], fail_listing=True), skipped_dataset_errors=_SKIPPED
    )
    with caplog.at_level("ERROR"):
        list(group.fetch_entries())
    assert any(
        r.levelname == "ERROR" and "dead" in r.getMessage() and r.exc_info for r in caplog.records
    )


def test_multidataset_stops_at_the_first_error_by_default():
    """Unchanged behaviour for groups that don't opt in (e.g. YouTube, which raises on
    purpose to stop the whole run when its proxy is down)."""
    last = _GroupedDataset(name="last", nums=[5, 6])
    group = _group(
        _GroupedDataset(name="first", nums=[1, 2]),
        _GroupedDataset(name="dead", nums=[3, 4], fail_listing=True),
        last,
    )
    seen = []
    with pytest.raises(ConnectionError, match="dead is unreachable"):
        for article in group.fetch_entries():
            seen.append(article.meta["number"])
    assert seen == [1, 2]


def test_multidataset_does_not_swallow_an_interrupted_run():
    """Only errors are isolated: stopping the run (Ctrl-C, a cancelled job) still stops it."""
    dataset = _GroupedDataset(name="first", nums=[1])
    group = _group(dataset, _GroupedDataset(name="last", nums=[2]), skipped_dataset_errors=_SKIPPED)
    with patch.object(_GroupedDataset, "process_entry", side_effect=KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            list(group.fetch_entries())


def test_multidataset_only_skips_a_sub_dataset_for_the_listed_errors():
    """An error that is not about one source (the database being down, a bug) is not
    repeated once per sub-dataset: it stops the run straight away (review of #263)."""
    last = _GroupedDataset(name="last", nums=[3])
    group = _group(
        _GroupedDataset(name="first", nums=[1]),
        _GroupedDataset(name="broken", nums=[2]),
        last,
        skipped_dataset_errors=(ConnectionError,),
    )
    seen = []
    with patch.object(
        _GroupedDataset,
        "_load_outputted_items",
        side_effect=[set(), RuntimeError("database is down"), set()],
    ):
        with pytest.raises(RuntimeError, match="database is down"):
            for article in group.fetch_entries():
                seen.append(article.meta["number"])
    assert seen == [1]


def test_multidataset_forgets_the_failures_of_an_earlier_run():
    """The group object outlives a run (it sits in the module-level registry), so a second
    fetch in the same process must not report the first one's failures again."""
    flaky = _GroupedDataset(name="flaky", nums=[1], fail_listing=True)
    group = _group(flaky, _GroupedDataset(name="last", nums=[2]), skipped_dataset_errors=_SKIPPED)

    list(group.fetch_entries())
    with pytest.raises(RuntimeError, match="flaky"):
        group.finish()

    flaky.fail_listing = False
    assert _numbers(group.fetch_entries()) == [1, 2]
    group.finish()


def test_multidataset_reports_a_failure_once_per_run():
    group = _group(
        _GroupedDataset(name="dead", nums=[1], fail_listing=True), skipped_dataset_errors=_SKIPPED
    )
    list(group.fetch_entries())
    list(group.fetch_entries())
    with pytest.raises(RuntimeError) as err:
        group.finish()
    assert str(err.value).count("dead is unreachable") == 1


def test_fetch_entries_does_not_skip_failing_items_by_default(numbers_dataset):
    """Skipping an item whose fetch failed is opt-in (the HTML/RSS datasets opt in). Any
    other dataset still stops at the first error, whatever the error is."""
    import requests

    def process_entry(item):
        raise requests.exceptions.ReadTimeout("read timed out")

    with patch.object(numbers_dataset, "process_entry", side_effect=process_entry):
        with pytest.raises(requests.exceptions.ReadTimeout):
            list(numbers_dataset.fetch_entries())


# --- Problems that did not stop a fetch, and where they are reported (review of #263) ---
#
# A post that was skipped, or a listing that stopped early, must not be visible in the
# job log only. A dataset collects these; at the end of the run they either fail the
# run or, for a group that skips failing sources (the blogs), go into a report file
# that the fetch workflow turns into one standing GitHub issue.


class _FlakyNumbers(_GroupedDataset):
    """Skips an item that fails, the way the HTML datasets skip a post."""

    skipped_item_errors = (ValueError,)
    max_item_failures_in_a_row = 2


def test_fetch_entries_records_the_items_it_skipped():
    dataset = _FlakyNumbers(name="flaky", nums=[1, 2, 3], fail_on=2)
    assert _numbers(dataset.fetch_entries()) == [1, 3]
    assert dataset.take_problems() == ["could not fetch 2: ValueError: cannot process 2"]
    # taken means handed over: whoever took them reports them
    assert dataset.take_problems() == []


def test_fetch_entries_forgets_the_problems_of_an_earlier_run():
    dataset = _FlakyNumbers(name="flaky", nums=[1, 2, 3], fail_on=2)
    list(dataset.fetch_entries())
    dataset.fail_on = None
    assert _numbers(dataset.fetch_entries()) == [1, 2, 3]
    assert dataset.take_problems() == []


def test_finish_fails_the_run_when_items_were_skipped(numbers_dataset):
    """A dataset on its own has no one else to report to: what it fetched is stored, and
    the run then fails naming what it skipped."""
    numbers_dataset.skipped_item_errors = (ValueError,)

    def process_entry(item):
        raise ValueError(f"cannot process {item}")

    with patch.object(numbers_dataset, "_load_outputted_items", return_value=set()):
        with patch.object(numbers_dataset, "process_entry", side_effect=process_entry):
            numbers_dataset.nums = [7]
            assert list(numbers_dataset.fetch_entries()) == []
    with pytest.raises(RuntimeError, match="numbers: could not fetch 7: ValueError"):
        numbers_dataset.finish()


def test_finish_passes_when_nothing_was_skipped(numbers_dataset):
    with patch.object(numbers_dataset, "_load_outputted_items", return_value=set()):
        list(numbers_dataset.fetch_entries())
    numbers_dataset.finish()


def _troubled_group(**kwargs):
    return _group(
        _GroupedDataset(name="first", nums=[1]),
        _GroupedDataset(name="dead", nums=[2], fail_listing=True),
        _FlakyNumbers(name="flaky", nums=[3, 4, 5], fail_on=4),
        _GroupedDataset(name="last", nums=[6]),
        skipped_dataset_errors=_SKIPPED,
        **kwargs,
    )


def test_multidataset_finish_fails_the_run_naming_skipped_items_too():
    group = _troubled_group()
    assert _numbers(group.fetch_entries()) == [1, 3, 5, 6]
    with pytest.raises(RuntimeError) as err:
        group.finish()
    assert "dead: ConnectionError: dead is unreachable" in str(err.value)
    assert "flaky: could not fetch 4: ValueError: cannot process 4" in str(err.value)


def test_multidataset_writes_a_report_instead_of_failing_when_given_a_file(tmp_path):
    report = tmp_path / "failures.md"
    group = _troubled_group()
    list(group.fetch_entries())
    with patch.object(settings, "FETCH_FAILURES_FILE", str(report)):
        group.finish()

    text = report.read_text()
    assert "could not be fetched (1)" in text
    assert "- **dead**: `ConnectionError: dead is unreachable`" in text
    assert "fetched only in part (1)" in text
    assert "- **flaky**: `could not fetch 4: ValueError: cannot process 4`" in text
    assert "**first**" not in text and "**last**" not in text
    # the dead one comes before the partial one
    assert text.index("**dead**") < text.index("**flaky**")


def test_multidataset_writes_an_empty_report_after_a_clean_run(tmp_path):
    """Empty means clean. A missing file means the run never got to the end, which the
    workflow must be able to tell apart so that a crash does not close the issue."""
    report = tmp_path / "failures.md"
    report.write_text("left over from an earlier run")
    group = _group(
        _GroupedDataset(name="first", nums=[1]), skipped_dataset_errors=_SKIPPED
    )
    list(group.fetch_entries())
    with patch.object(settings, "FETCH_FAILURES_FILE", str(report)):
        group.finish()
    assert report.read_text() == ""


def test_multidataset_report_lists_a_failed_source_once(tmp_path):
    """A source given up on after failures in a row has skipped items too. It is listed as
    failed, not also as fetched in part."""
    report = tmp_path / "failures.md"
    group = _group(
        _FlakyNumbers(name="stalled", nums=[1, 2, 3], fail_on=None),
        skipped_dataset_errors=_SKIPPED,
    )
    with patch.object(_FlakyNumbers, "process_entry", side_effect=ValueError("timed out")):
        assert list(group.fetch_entries()) == []
    with patch.object(settings, "FETCH_FAILURES_FILE", str(report)):
        group.finish()
    text = report.read_text()
    assert text.count("**stalled**") == 1
    assert "could not be fetched (1)" in text and "only in part" not in text


def test_multidataset_still_fails_for_a_finish_error_when_given_a_file(tmp_path):
    """Only fetch failures go to the report. A sub-dataset's own finish() failing is
    something else and still fails the run."""
    report = tmp_path / "failures.md"
    group = _group(
        _GroupedDataset(name="dead", nums=[1], fail_listing=True),
        _GroupedDataset(name="last", nums=[2], finish_error="last: too many failed"),
        skipped_dataset_errors=_SKIPPED,
    )
    list(group.fetch_entries())
    with patch.object(settings, "FETCH_FAILURES_FILE", str(report)):
        with pytest.raises(RuntimeError) as err:
            group.finish()
    assert str(err.value) == "last: too many failed"
    assert "**dead**" in report.read_text()


def test_multidataset_that_skips_nothing_ignores_the_report_file(tmp_path):
    """The report is for groups that carry on past a failing source. Any other group has
    stopped at the first error already, and fails for its skipped items as before."""
    report = tmp_path / "failures.md"
    group = _group(_FlakyNumbers(name="flaky", nums=[3, 4, 5], fail_on=4))
    list(group.fetch_entries())
    with patch.object(settings, "FETCH_FAILURES_FILE", str(report)):
        with pytest.raises(RuntimeError, match="flaky: could not fetch 4"):
            group.finish()
    assert not report.exists()


def test_failure_report_keeps_error_text_inert():
    """Error text comes from other people's servers: it must not be able to add markup,
    break the list or mention anyone on GitHub."""
    text = failure_report(
        "blogs",
        failed=[("evil", "HTTPError: `rm`\n- **fake**: ok @someone <b>hi</b>")],
        partial=[("long", "x" * 2000)],
    )
    lines = text.splitlines()
    evil = next(line for line in lines if line.startswith("- **evil**"))
    assert evil == "- **evil**: `HTTPError: 'rm' - **fake**: ok @someone <b>hi</b>`"
    assert len(next(line for line in lines if line.startswith("- **long**"))) < 600
    assert sum(line.startswith("- ") for line in lines) == 2


def test_failure_report_is_empty_when_nothing_failed():
    assert failure_report("blogs", failed=[], partial=[]) == ""


# GitHub rejects an issue body over 65,536 characters, which would fail the report step
# and leave the issue with the previous run's content (second review of #263).


def _problem_lines(text, source):
    return [line for line in text.splitlines() if line.startswith(f"- **{source}**")]


def test_failure_report_lists_at_most_ten_problems_per_source():
    partial = [("flaky", f"could not fetch post-{i}") for i in range(150)]
    partial.append(("other", "could not fetch post-x"))
    text = failure_report("blogs", failed=[], partial=partial)

    lines = _problem_lines(text, "flaky")
    assert lines[:10] == [f"- **flaky**: `could not fetch post-{i}`" for i in range(10)]
    assert lines[10:] == ["- **flaky**: …and 140 more"]
    # the other source is not crowded out, and the heading still counts sources
    assert _problem_lines(text, "other") == ["- **other**: `could not fetch post-x`"]
    assert "fetched only in part (2)" in text


@pytest.mark.parametrize("count", (1, 10))
def test_failure_report_lists_up_to_ten_problems_in_full(count):
    partial = [("flaky", f"could not fetch post-{i}") for i in range(count)]
    text = failure_report("blogs", failed=[], partial=partial)
    assert len(_problem_lines(text, "flaky")) == count
    assert "more" not in text


def test_failure_report_counts_a_single_problem_left_out():
    partial = [("flaky", f"could not fetch post-{i}") for i in range(11)]
    text = failure_report("blogs", failed=[], partial=partial)
    assert _problem_lines(text, "flaky")[10:] == ["- **flaky**: …and 1 more"]


def test_failure_report_fits_in_an_issue_body():
    """Ten long lines for each of many sources is still too much: the report is cut at a
    line, says how many problems it left out, and keeps the failed sources, which come first."""
    failed = [(f"dead-{i}", "ConnectionError: " + "x" * 600) for i in range(20)]
    partial = [(f"flaky-{i}", f"post-{n}: " + "y" * 600) for i in range(40) for n in range(10)]
    text = failure_report("blogs", failed=failed, partial=partial)

    assert len(text) <= 60_000
    lines = text.splitlines()
    shown = [line for line in lines if line.startswith("- ")]
    # no line is cut in the middle, where it would leave its inline code open
    assert all(line.endswith("…`") for line in shown)
    assert all(_problem_lines(text, f"dead-{i}") for i in range(20))
    left_out = re.fullmatch(r"…and (\d+) more problems left out to fit in an issue\.", lines[-1])
    assert left_out, lines[-1]
    assert len(shown) + int(left_out.group(1)) == 20 + 400
    # most of the room is used
    assert len(text) > 50_000


def test_failure_report_cut_counts_the_problems_behind_each_line():
    """A source's "…and N more" line stands for N problems, and the count of what was cut
    off says so."""
    partial = [(f"flaky-{i}", f"post-{n}: " + "y" * 600) for i in range(40) for n in range(150)]
    text = failure_report("blogs", failed=[], partial=partial)

    assert len(text) <= 60_000
    lines = text.splitlines()
    shown = 0
    for line in lines:
        if more := re.fullmatch(r"- \*\*flaky-\d+\*\*: …and (\d+) more", line):
            shown += int(more.group(1))
        elif line.startswith("- "):
            shown += 1
    left_out = re.fullmatch(r"…and (\d+) more problems left out to fit in an issue\.", lines[-1])
    assert left_out, lines[-1]
    assert shown + int(left_out.group(1)) == 40 * 150


def test_failure_report_of_ordinary_size_is_not_cut():
    failed = [(f"dead-{i}", "ConnectionError: " + "x" * 600) for i in range(19)]
    text = failure_report("blogs", failed=failed, partial=[])
    assert text.count("- **dead-") == 19
    assert "left out" not in text
