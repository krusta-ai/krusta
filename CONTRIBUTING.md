# Contributing to Krusta

Thanks for helping. This page is the whole workflow, from picking an issue to the merge.
The detailed rules live in companion pages:

- [Rust style guide](docs/contributing/rust-style.md): how code in this repository is written.
- [Library policy](docs/contributing/library-policy.md): public API, RFCs, semver, MSRV,
  features and dependencies.
- [Labels](docs/contributing/labels.md): how issues and pull requests are labelled.
- [Releasing](docs/contributing/releasing.md): the checklist maintainers follow to cut a
  release.

[`AGENTS.md`](AGENTS.md) is the short version of all of this, for coding agents and for
reviewers who want a checklist. If anything here disagrees with an RFC in [`docs/rfcs/`](docs/rfcs)
(Proposed or Accepted), the RFC wins and this page has a bug.

## Before you start

1. **Find or open an issue.** Every change starts from an issue; only a typo fix from a
   fork may skip it. Use the issue forms: they apply the first labels for you. Issues labelled
   [`good first issue`](https://github.com/krusta-ai/krusta/labels/good%20first%20issue) are
   small and well described; [`help wanted`](https://github.com/krusta-ai/krusta/labels/help%20wanted)
   means maintainers would welcome an outside pull request.
2. **Say you are on it.** Comment on the issue so nobody duplicates the work. A maintainer
   assigns it to you.
3. **Design first when the public API changes.** A new public type or trait, a change to a
   wire type, or a new connector needs an RFC or an RFC amendment before the code (see the
   [library policy](docs/contributing/library-policy.md#rfcs)).
4. **Security problems are not issues.** Report them privately, as described in
   [`SECURITY.md`](SECURITY.md).

## Your first contribution

New here? This is the shortest path from a fresh clone to a merged pull request. Each step
links to the section with the details.

1. **Pick an issue.** Start with
   [`good first issue`](https://github.com/krusta-ai/krusta/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22good%20first%20issue%22%20no%3Aassignee):
   small, well described and unassigned. When you know your way around, try
   [`help wanted`](https://github.com/krusta-ai/krusta/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22help%20wanted%22%20no%3Aassignee).
   Comment on the issue to claim it.
2. **Set up** the toolchain ([Set up](#set-up)) and fork the repository.
3. **Create a branch** named after the issue, for example `fix/231-sqlite-busy-timeout`
   ([Branches](#branches)).
4. **Make the change** with a test that fails without it, following the
   [style guide](docs/contributing/rust-style.md).
5. **Run the quality gate**: `cargo xtask quality --json` must print `"ok": true`.
6. **Open a pull request** with a title like `krusta-core: reject empty tool names`, fill in
   the template and write `Fixes #N` ([Pull requests](#pull-requests)).
7. **Answer the review.** Push new commits for each round; a maintainer squash-merges when
   CI is green and the review is approved ([Review](#review)).

## Questions

Questions about using or building Krusta go to
[GitHub Discussions](https://github.com/krusta-ai/krusta/discussions), not to issues. Issues
are for bugs, features, improvements, documentation and design proposals, each with its own
form. If a discussion turns out to describe a bug or a missing feature, a maintainer converts
it into an issue.

## Set up

You need the Rust toolchain from [`rust-toolchain.toml`](rust-toolchain.toml) (stable, with
`rustfmt` and `clippy`; `rustup` installs it on first use). The minimum supported Rust
version is 1.89; a few optional crates declare more, and `cargo xtask msrv --install` checks
each crate with its own. Optional tools that the quality gate runs when present:

```sh
cargo install cargo-deny cargo-machete cargo-hack cargo-semver-checks cargo-dylint dylint-link --locked
```

The TypeScript parts (the Studio UI in `ui/` and the client in `clients/ts/`) use pnpm
(`pnpm install` at the repository root); see [`clients/ts/README.md`](clients/ts/README.md).

## Branches

`main` is always releasable. Nobody pushes to it directly: every change lands through a
pull request.

Name your branch `<type>/<issue>-<short-description>`, in lowercase with hyphens:

| Type | Use for | Example |
|---|---|---|
| `feat` | a new capability | `feat/142-redis-cache-ttl` |
| `fix` | a bug fix | `fix/231-sqlite-busy-timeout` |
| `refactor` | structure or idiom, same behaviour | `refactor/240-core-error-builders` |
| `style` | lints, formatting, naming, doc comments | `style/245-agent-doc-comments` |
| `perf` | performance, with a benchmark | `perf/250-trace-batching` |
| `test` | tests only | `test/252-server-sse-cancel` |
| `docs` | documentation and examples | `docs/260-quick-start` |
| `chore` | CI, release, tooling, dependencies | `chore/560-check-branch-names` |

The types are the [Conventional Commits](https://www.conventionalcommits.org/) types this
repository uses, and the type matches the issue's `type:*` label (`type:rfc` work uses
`docs`, `type:security` uses `fix`). The rest of the rule:

- The issue number is required: every pull request from a branch of this repository fixes
  an issue, so open one first, even for a small change.
- The description is a few words in lowercase kebab-case (`a-z`, `0-9` and single hyphens).
- The whole name is at most 60 characters.
- No personal names, tool names (such as an editor or assistant prefix) or dates.

The `Branch name` workflow checks this on every pull request from a branch of this
repository, with [`.github/scripts/check-branch-name.sh`](.github/scripts/check-branch-name.sh);
run the script yourself to check a name before you push. Pull requests from forks are not
checked, since their branch names are outside this repository, but please follow the rule
there too. Dependabot's pull requests are exempt. If the check fails, push the branch under a
valid name, open a new pull request that links the old one, and close the old one.
Branches are deleted when their pull request merges.

## Commits

- Write the subject as `<crate or area>: <imperative summary>`, at most 72 characters, with
  no trailing period: `krusta-core: reject empty tool names`,
  `ci: cache the cargo registry`, `docs: explain thread ids`.
- Use the body for the *why*, wrapped at 72 columns.
- Keep each commit buildable. You do not need to squash while you work: the pull request is
  squash-merged, and its title becomes the commit subject on `main`.
- Sign off is not required. By contributing you agree that your work is dual licensed under
  MIT and Apache-2.0, as stated in the [README](README.md#license).

## Pull requests

1. **One concern per pull request.** Behaviour parity first, improvements in a separate
   pull request. A reviewer should be able to read it in one sitting.
2. **Title** like a commit subject (`krusta-agent: stop the tool loop on cancellation`).
3. **Body**: fill in the template. Link the issue with `Fixes #N` so it closes on merge.
4. **Tests**: every behaviour change comes with a test that fails without it.
5. **Quality gate**: run it before you ask for review.

   ```sh
   cargo xtask quality --json   # must print "ok": true
   ```

   It runs fmt, clippy, Krusta's own lints (`lints/`), tests and doctests, rustdoc, schema
   drift, error sources, cargo-deny, cargo-machete, each Cargo feature on its own
   (cargo-hack) and, after the first release, cargo-semver-checks against the latest
   `vX.Y.Z` tag. CI runs the same command with `--strict`, plus MSRV, templates, backend
   conformance, the lints' UI tests and the TypeScript client.
6. **Wire types**: if you changed one, run `cargo xtask schema` and commit `spec/schemas/`.
   Never edit `spec/schemas/` by hand.
7. **Labels**: the pull request carries the same `type:*` and `crate:*` labels as its issue,
   plus `semver:breaking` if it breaks public API or the wire format.
8. **Draft** pull requests are welcome for early feedback. Mark ready when CI is green.

### Review

- Every pull request needs a review before it merges. Reviewers check the code against the
  RFCs, the [style guide](docs/contributing/rust-style.md) and `AGENTS.md`, and look for a
  failing-then-passing test.
- Review comments are either blocking (must change) or prefixed with `nit:` (optional).
  Resolve a thread when you have addressed it, or reply why not.
- Push new commits instead of force-pushing while a review is in progress, so reviewers see
  what changed. Rebase on `main` only when there is a conflict.
- Maintainers merge with **squash merge** once CI is green and the review is approved.
- A maintainer's own pull request is reviewed by another maintainer. While the project has
  a single maintainer, an independent automated review stands in: its findings are fixed
  (security findings always for real, never waived) and it reviews again before the merge.

## Issues

A good issue stands on its own: someone who has never seen the discussion that led to it
can pick it up. Write titles as `<crate or area>: <imperative summary>` and, for problems,
use the sections **Problem** (what is wrong and why it matters), **Location** (file and line,
when known) and **Suggested fix**. Maintainers triage new issues within a few days: they set
`type:*`, `priority:*`, the area and, for roadmap work, the `phase:N` label and milestone.

Pick the form that fits: **Bug report**, **Feature request**, **Code improvement**,
**Documentation** or **Design proposal (RFC)**. Blank issues are turned off so every issue
starts with the sections a maintainer needs.

## Labels

You rarely set labels yourself: the issue forms add the first ones and maintainers finish
triage. What each group means, in short (the full list is in
[`docs/contributing/labels.md`](docs/contributing/labels.md)):

- `type:*` (exactly one): what kind of change. It also gives the branch prefix: `type:feature`
  is `feat/`, `type:bug` is `fix/`, `type:docs` and `type:rfc` are `docs/`.
- `priority:p0` to `priority:p3` (required on issues, optional on pull requests): how
  urgent; `p2` is the default.
- `crate:*` or `area:*`: where the change lives.
- `good first issue` and `help wanted`: open to new contributors.
- `status:*`: `needs-triage`, `needs-info` (waiting on the author) or `blocked`.
- `semver:breaking` (pull requests): breaks the public API or the wire format.

## Code of conduct

Be kind and assume good intent. Critique code, not people. Maintainers may hide comments or
block users who make the project unwelcoming.
