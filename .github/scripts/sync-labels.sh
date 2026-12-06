#!/usr/bin/env bash
# Creates or updates the labels listed in .github/labels.json on one repository.
#
#   sync-labels.sh <owner/repo> [labels.json]
#
# A label with `renamed_from` renames the old label when it exists, so the issues that carry
# it keep it under the new name. A label with `repos` is only synced to those repositories
# (matched on the repository name). Labels that are not in the file are left alone.
# Needs `gh` (authenticated) and `jq`.
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <owner/repo> [labels.json]" >&2
  exit 2
fi
repo="$1"
file="${2:-$(dirname "$0")/../labels.json}"
name="$(tr '[:upper:]' '[:lower:]' <<<"${repo#*/}")"

# GitHub label names are case-insensitive, so compare them in lowercase.
existing="$(gh api "repos/$repo/labels?per_page=100" --paginate --jq '.[].name | ascii_downcase')"
has() { grep -Fxq -- "$(tr '[:upper:]' '[:lower:]' <<<"$1")" <<<"$existing"; }
urlencode() { jq -rn --arg s "$1" '$s|@uri'; }

jq -c --arg r "$name" '.labels[] | select((.repos // [$r]) | index($r))' "$file" |
  while IFS= read -r label; do
    new="$(jq -r .name <<<"$label")"
    color="$(jq -r .color <<<"$label")"
    desc="$(jq -r .description <<<"$label")"
    old="$(jq -r '.renamed_from // empty' <<<"$label")"
    if has "$new"; then
      target="$new"
    elif [[ -n "$old" ]] && has "$old"; then
      target="$old"
    else
      gh api -X POST "repos/$repo/labels" -f name="$new" -f color="$color" -f description="$desc" >/dev/null
      echo "created  $new"
      continue
    fi
    gh api -X PATCH "repos/$repo/labels/$(urlencode "$target")" \
      -f new_name="$new" -f color="$color" -f description="$desc" >/dev/null
    if [[ "$target" == "$new" ]]; then echo "updated  $new"; else echo "renamed  $target -> $new"; fi
  done
