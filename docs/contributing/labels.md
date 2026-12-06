# Labels

Labels say what an issue or pull request is, how urgent it is and which part of Krusta it
touches. The full list, for all three repositories, is defined in [`.github/labels.json`](../../.github/labels.json) and
applied to the Krusta repositories with
[`.github/scripts/sync-labels.sh`](../../.github/scripts/sync-labels.sh). Change labels by
editing that file in a pull request, not in the GitHub UI.

## What every issue carries

| Group | How many | Set by |
|---|---|---|
| `type:*` | exactly one | the issue form (the code improvement form leaves it to triage) |
| `priority:*` | exactly one | a maintainer at triage |
| `crate:*` or `area:*` | one or more | the author or a maintainer |
| `phase:N` + milestone | for roadmap work | a maintainer |

New issues start with `status:needs-triage`. Triage removes it once type, priority and
area are set. Pull requests carry the same `type:*` and `crate:*` labels as the issue they
fix; priority is optional on pull requests.

## Type

| Label | Use for |
|---|---|
| `type:bug` | Wrong behaviour: the code does not do what its docs or RFC say |
| `type:feature` | A new capability |
| `type:refactor` | Structure or idiom changes with the same behaviour |
| `type:style` | Lints, formatting, naming, doc comments, or code that breaks a written style rule without a bug |
| `type:perf` | Faster or leaner, with a benchmark |
| `type:test` | Tests only: missing coverage, flaky or slow tests |
| `type:docs` | Documentation and examples |
| `type:security` | Hardening. Vulnerabilities are reported privately first (see [`SECURITY.md`](../../SECURITY.md)) |
| `type:chore` | Maintenance: CI, release, tooling, dependencies |
| `type:rfc` | A design to agree on before coding, in `docs/rfcs/` |
| `type:epic` | Tracks a group of sub-issues |

When two fit, pick the one that describes the user-visible effect: a refactor that fixes a
bug is `type:bug`.

## Priority

| Label | Meaning |
|---|---|
| `priority:p0` | Critical: exploitable security problem, data loss, or `main` broken. Drop everything |
| `priority:p1` | High: a bug users will hit, or a broken contract rule. Next in line |
| `priority:p2` | Medium: the default |
| `priority:p3` | Low: nice to have, cosmetic |

## Where

- `crate:<name>` (repository `krusta` only): the crate the change lives in, for example
  `crate:core` for `krusta-core`, `crate:krusta` for the facade, `crate:xtask` for
  repository automation.
- In `krusta`, code changes carry `crate:*` (CLI code is `crate:cli`); add an `area:*` only
  when the change belongs to a roadmap area that spans crates.
- `area:<name>`: the product area across crates and repositories (`area:agents`,
  `area:storage`, `area:observe`, `area:spec`, `area:docs`, ...). Use it for epics, roadmap
  items, and in `krusta-site` and `krusta-platform`, which have no crates.

## Status

| Label | Meaning |
|---|---|
| `status:needs-triage` | New; type, priority and area not set yet |
| `status:needs-info` | Waiting on the author for details or a reproduction |
| `status:blocked` | Waiting on another issue, an RFC or an external project (say which in a comment) |

There is no "in progress" label: an assignee and a linked pull request say that.

## Other labels

| Label | Meaning |
|---|---|
| `semver:breaking` | Breaks public API or the wire format (see the [library policy](library-policy.md#versioning-and-semver)) |
| `good first issue` | Small, self-contained, with the location and the fix described. Good for newcomers |
| `help wanted` | Maintainers welcome an outside contribution |
| `phase:N` | Roadmap phase, with the matching milestone (see [`docs/roadmap.md`](../roadmap.md)) |
| `accessibility` | A barrier for people with disabilities |
| `duplicate`, `invalid`, `wontfix`, `question` | Why an issue was closed, or that it is a question |

Labels added by automation: `dependencies`, `rust`, `github_actions`, `javascript`
(Dependabot; `javascript` in `krusta-site`), `scheduled-check` (scheduled CI checks), `claude-audit` (weekly automated
audit, which also sets `type:*` and `priority:*`), `stale` and `pinned` (stale pull
request check).
