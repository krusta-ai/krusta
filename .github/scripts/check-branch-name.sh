#!/usr/bin/env bash
# Checks that a branch name follows CONTRIBUTING.md ("Branches"):
#
#   <type>/<issue>-<short-description>
#
# `type` is one of the Conventional Commits types this repository uses, `issue` is the
# number of the issue the branch fixes, and the description is lowercase kebab-case. The
# whole name is at most 60 characters. Dependabot branches are exempt.
#
#   check-branch-name.sh <branch>      exits 0 when the name is valid, 1 otherwise
#   check-branch-name.sh --self-test   checks the rule against known good and bad names
set -euo pipefail

types='feat|fix|refactor|style|perf|test|docs|chore'
pattern="^(${types})/[1-9][0-9]*-[a-z0-9]+(-[a-z0-9]+)*$"
max_len=60

# Prints nothing and returns 0 for a valid name; prints the reason and returns 1 otherwise.
check() {
  local name="$1"
  case "$name" in
    dependabot/*) return 0 ;;
  esac
  if ((${#name} > max_len)); then
    echo "branch name is ${#name} characters long; the limit is ${max_len}"
    return 1
  fi
  if [[ ! "$name" =~ $pattern ]]; then
    echo "branch name does not match <type>/<issue>-<short-description>"
    return 1
  fi
}

self_test() {
  local failed=0 name
  for name in feat/142-redis-cache-ttl fix/7-typo docs/547-rfc-0012-run-execution \
    chore/560-check-branch-names dependabot/cargo/serde-1.0.200; do
    if ! check "$name" >/dev/null; then
      echo "expected valid: $name"
      failed=1
    fi
  done
  for name in main docs/rfc-0012-run-execution claude/project-thread-abc feature/12-x \
    feat/12 feat/12- feat/012-x feat/12-Redis feat/12_redis feat/12-redis--ttl \
    "feat/12-$(printf 'a%.0s' {1..60})"; do
    if check "$name" >/dev/null; then
      echo "expected invalid: $name"
      failed=1
    fi
  done
  if ((failed == 0)); then echo "self-test passed"; fi
  return "$failed"
}

if [[ $# -ne 1 ]]; then
  echo "usage: $0 <branch> | --self-test" >&2
  exit 2
fi
if [[ "$1" == "--self-test" ]]; then
  self_test
  exit
fi

if ! reason="$(check "$1")"; then
  cat >&2 <<MSG
Invalid branch name '$1': ${reason}.

Name branches <type>/<issue>-<short-description>, for example feat/142-redis-cache-ttl,
with <type> one of: ${types//|/, }.
See "Branches" in CONTRIBUTING.md. To rename this branch and keep the pull request
history, push it under the new name and open a new pull request that links this one.
MSG
  exit 1
fi
echo "Branch name '$1' is valid."
