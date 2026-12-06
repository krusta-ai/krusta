#!/usr/bin/env bash
# Opens, updates or closes the one tracking issue of a scheduled check.
#
#   report-issue.sh open  "<title>" <label> <body-file>
#   report-issue.sh close "<title>" <label>
#
# `open` creates the issue, or quietly replaces the body of the open issue with the same
# title, so a check that keeps failing does not send a notification every run.
# `close` closes that issue, if one is open, once the check passes again.
# Needs GH_TOKEN (with issues: write) and GH_REPO.
set -euo pipefail

action="$1"
title="$2"
label="$3"

gh label create "$label" --color fbca04 --description "Opened by a scheduled check" >/dev/null 2>&1 || true

number="$(gh issue list --state open --label "$label" --limit 100 --json number,title \
  | jq -r --arg t "$title" '.[] | select(.title == $t) | .number' | head -n1)"

case "$action" in
  open)
    body="$4"
    if [[ -n "$number" ]]; then
      gh issue edit "$number" --body-file "$body"
      echo "Updated #$number"
    else
      gh issue create --title "$title" --label "$label" --body-file "$body"
    fi
    ;;
  close)
    if [[ -n "$number" ]]; then
      gh issue close "$number" --comment "The scheduled check passes again. Closing."
    fi
    ;;
  *)
    echo "unknown action: $action" >&2
    exit 2
    ;;
esac
