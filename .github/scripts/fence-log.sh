#!/usr/bin/env bash
# Prints a log file inside a Markdown code fence that its content cannot close.
#
#   fence-log.sh <file> [last-n-lines]
#
# Logs come from tools that run untrusted code, so before fencing: drop control characters
# except tab and newline (a lone carriage return ends a line for Markdown renderers), then
# drop every line that starts with `~~~`, which could close the fence. Inside the fence,
# @mentions, links and images do not render.
set -euo pipefail

file="$1"
lines="${2:-}"

echo "~~~~~~~~~~text"
if [[ -n "$lines" ]]; then
  tr -d '\000-\010\013-\037\177' < "$file" | sed '/^[[:space:]]*~~~/d' | tail -n "$lines"
else
  tr -d '\000-\010\013-\037\177' < "$file" | sed '/^[[:space:]]*~~~/d'
fi
echo "~~~~~~~~~~"
