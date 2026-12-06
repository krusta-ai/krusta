<!-- Title: `<crate or area>: <imperative summary>`, for example `krusta-core: reject empty tool names`. -->

## What and why

<!-- What this changes and why. Link the issue: "Fixes #123". -->

Fixes #

## How it was tested

<!-- The test that fails without this change, and anything you checked by hand. -->

## Checklist

- [ ] One concern in this pull request; behaviour changes are separate from refactors.
- [ ] `cargo xtask quality --json` prints `"ok": true`.
- [ ] A test fails without this change (or: no behaviour changed).
- [ ] Public items have doc comments; examples are doctests.
- [ ] Wire types changed: I ran `cargo xtask schema` and committed `spec/schemas/` (or: no wire type changed).
- [ ] Public API or wire format: follows its RFC in `docs/rfcs/`, and breaking changes are labelled `semver:breaking` (or: no public change).
- [ ] Async code does no blocking I/O, and cleanup survives a dropped future.
- [ ] External calls have a timeout and a size cap; errors use the right `ErrorCode` and keep their source.
- [ ] Code that differs from a trait's rustdoc or a Proposed RFC updates it in this PR (an Accepted RFC changes first, in its own PR).
- [ ] No new dependency, or it was approved in the issue.
