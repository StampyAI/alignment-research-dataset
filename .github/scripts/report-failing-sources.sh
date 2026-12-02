#!/usr/bin/env bash
# Keep one standing issue about the sources a fetch could not get.
#
#   report-failing-sources.sh <report file> <issue title>
#
# The report file is written by the fetch (settings.FETCH_FAILURES_FILE):
#   - missing:   the fetch never reached its end, so nothing is known about the
#                sources. The issue is left as it is.
#   - not empty: its content becomes the body of the open issue with that title,
#                which is created if there is none. Editing a body notifies no
#                one, so watchers hear about it once, when the issue is opened.
#   - empty:     every source was fetched. The open issue, if any, is closed.
#
# Needs `gh` (with GH_TOKEN and GH_REPO set, and `issues: write`) and `jq`.
# RUN_URL, if set, is linked from the issue.
set -euo pipefail

report="$1"
title="$2"

if [ ! -f "$report" ]; then
  echo "No report at $report: the fetch did not finish, leaving the issue alone."
  exit 0
fi

# The oldest open issue with exactly this title. Listed rather than searched,
# so that an issue opened moments ago is found too.
number=$(gh issue list --state open --limit 1000 --json number,title |
  jq -r --arg title "$title" 'map(select(.title == $title)) | sort_by(.number) | .[0].number // empty')

if [ -s "$report" ]; then
  body=$(mktemp)
  cat "$report" > "$body"
  if [ -n "${RUN_URL:-}" ]; then
    printf '\nLast updated by %s\n' "$RUN_URL" >> "$body"
  fi
  if [ -n "$number" ]; then
    echo "Updating issue #$number"
    gh issue edit "$number" --body-file "$body"
  else
    echo "Opening a new issue"
    gh issue create --title "$title" --body-file "$body"
  fi
elif [ -n "$number" ]; then
  echo "Nothing failed: closing issue #$number"
  gh issue close "$number" --comment "The last run fetched every source without failures.${RUN_URL:+ $RUN_URL}"
else
  echo "Nothing failed and no issue is open."
fi
