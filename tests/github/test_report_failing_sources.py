"""The script behind the "Report failing blog sources" workflow step, run against a
stand-in `gh` that records what it was asked to do. What this cannot cover is GitHub
itself: the token, its `issues: write` permission and the real `gh`."""
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).parents[2] / ".github/scripts/report-failing-sources.sh"
TITLE = "Blog sources failing"

pytestmark = pytest.mark.skipif(
    not (shutil.which("bash") and shutil.which("jq")), reason="needs bash and jq"
)

FAKE_GH = """#!/usr/bin/env bash
# Records every call. Answers `issue list` with $FAKE_OPEN_ISSUES, and keeps a copy of
# any --body-file, since the script's own copy is a temporary file.
printf '%s\\n' "$*" >> "$FAKE_GH_LOG"
if [ "$1 $2" = "issue list" ]; then
  printf '%s' "$FAKE_OPEN_ISSUES"
fi
while [ $# -gt 0 ]; do
  if [ "$1" = "--body-file" ]; then cat "$2" > "$FAKE_GH_BODY"; fi
  shift
done
"""


@pytest.fixture
def run(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gh = bin_dir / "gh"
    gh.write_text(FAKE_GH)
    gh.chmod(0o755)
    log, body = tmp_path / "gh.log", tmp_path / "body.md"

    def run(report, open_issues=(), run_url="https://github.invalid/runs/1", title=TITLE):
        log.write_text("")
        env = {
            **os.environ,
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "FAKE_GH_LOG": str(log),
            "FAKE_GH_BODY": str(body),
            "FAKE_OPEN_ISSUES": json.dumps(
                [{"number": number, "title": title} for number, title in open_issues]
            ),
            "RUN_URL": run_url,
        }
        result = subprocess.run(
            ["bash", str(SCRIPT), str(report), title], env=env, capture_output=True, text=True
        )
        assert result.returncode == 0, result.stderr
        calls = log.read_text().splitlines()
        assert calls[:1] in ([], ["issue list --state open --limit 1000 --json number,title"])
        return calls[1:], (body.read_text() if body.exists() else None)

    return run


@pytest.fixture
def report(tmp_path):
    path = tmp_path / "fetch-failures.md"
    path.write_text("### Sources that could not be fetched (1)\n\n- **carado.moe**: `gone`\n")
    return path


def test_opens_an_issue_when_sources_failed_and_none_is_open(run, report):
    calls, body = run(report, open_issues=[(7, "Something else"), (9, "Blog sources failing?")])
    assert len(calls) == 1
    assert calls[0].startswith(f"issue create --title {TITLE} --body-file ")
    assert body.startswith("### Sources that could not be fetched (1)")
    assert body.endswith("\nLast updated by https://github.invalid/runs/1\n")


def test_updates_the_open_issue_instead_of_opening_another(run, report):
    calls, body = run(report, open_issues=[(7, "Something else"), (12, TITLE)])
    assert len(calls) == 1
    assert calls[0].startswith("issue edit 12 --body-file ")
    assert "**carado.moe**" in body


def test_updates_the_oldest_one_if_there_are_several(run, report):
    calls, _ = run(report, open_issues=[(30, TITLE), (12, TITLE)])
    assert calls[0].startswith("issue edit 12 ")


def test_closes_the_open_issue_after_a_clean_run(run, report):
    report.write_text("")
    calls, _ = run(report, open_issues=[(12, TITLE)])
    assert calls == [
        "issue close 12 --comment The last run fetched every source without failures."
        " https://github.invalid/runs/1"
    ]


def test_does_nothing_after_a_clean_run_with_no_open_issue(run, report):
    report.write_text("")
    calls, _ = run(report, open_issues=[(7, "Something else")])
    assert calls == []


def test_leaves_the_issue_alone_when_the_fetch_never_finished(run, tmp_path):
    """No report file: the fetch crashed or was cancelled before its end, which says
    nothing about the sources. In particular the issue must not be closed."""
    calls, _ = run(tmp_path / "missing.md", open_issues=[(12, TITLE)])
    assert calls == []


def test_does_not_change_the_report_file(run, report):
    before = report.read_text()
    run(report)
    assert report.read_text() == before


def test_works_without_a_run_url(run, report):
    _, body = run(report, run_url="")
    assert "Last updated" not in body
