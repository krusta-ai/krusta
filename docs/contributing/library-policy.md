# Library policy

Rules for what Krusta exposes and how it changes. They protect users who depend on the
`krusta` crate and on the HTTP API from breaking without warning.

## Public API

- **`krusta` is the only crate users import.** It re-exports what users need from the
  internal crates (`krusta-core`, `krusta-agent`, ...). Internal crates can be split,
  merged or renamed without breaking users, so their own public items are not a promise.
- **A public item is a promise.** Anything reachable from `krusta` is public API: types,
  fields, trait methods, enum variants, re-exports, feature names, and the behaviour that
  the docs describe. Keep items `pub(crate)` until a user needs them.
- **Contract rules live in rustdoc.** What an implementation of a connector trait must do
  is written in the trait's doc comment, and checked by the conformance suite in
  `krusta-testkit`. A backend that cannot follow a rule returns `ErrorCode::Unsupported`;
  it never behaves differently in silence.
- **Errors are part of the API.** Callers branch on `ErrorCode`, so changing the code a
  function returns for a given failure is a behaviour change.

## RFCs

Design decisions are written down in [`docs/rfcs/`](../rfcs) before they are coded. An RFC
is needed for:

- a new public type or trait, or a change to an existing one;
- any change to a wire type, the HTTP API or a streamed event;
- a new connector trait or a new kind of backend;
- anything that contradicts an RFC, whether `Proposed` or `Accepted`.

An RFC is not needed for bug fixes, internal refactors, docs, tests, or a new backend that
implements an existing trait.

Process: open an issue labelled `type:rfc`, then a pull request that adds
`docs/rfcs/NNNN-short-title.md` from the template in the [RFC index](../rfcs/README.md). The
RFC holds the complete types (structs, enums, traits, errors, with doc comments) and the
reasons behind them. It merges as `Accepted` after discussion, as the [RFC index](../rfcs/README.md) says; the code
follows in separate pull requests that reviewers check against it. RFCs still marked
`Proposed` (the phase 0 set) bind the code in the same way until they change. Changing an
RFC takes a new pull request
that says what changed and why.

## Versioning and semver

Krusta follows [Semantic Versioning](https://semver.org/) as Cargo applies it:

- **Before 0.1.0**, roadmap phases 1 to 7 each end with a pre-release
  `0.1.0-alpha.N`, where `N` is the phase number (`0.1.0-alpha.1` closes Phase 1). Phase 8
  ends with `0.1.0`. A fix published between two phases adds a number (`0.1.0-alpha.1.1`).
  Pre-releases may break anything. Cargo picks a pre-release only when the version
  requirement names one, and such a requirement also accepts later pre-releases and
  releases up to 0.2.0: pin one with `=0.1.0-alpha.N` to avoid a breaking update. For the
  same reason, in a pre-release, workspace crates depend on each other with an exact `=`
  requirement.
- **From 0.1.0 until 1.0** (`0.y.z`), a breaking change bumps `y` and anything else bumps
  `z`.
- **From 1.0**, breaking changes wait for the next major version.
- All workspace crates share one version, set in the workspace `Cargo.toml`.

Breaking changes include: removing or renaming a public item; adding a required trait
method without a default; adding a field to a struct with public fields that users can build
with a literal; adding a variant to an enum that is not `#[non_exhaustive]`; tightening
generic bounds; raising the MSRV in a patch release; removing a Cargo feature. Pull requests
that break the public API or the wire format carry the `semver:breaking` label and say so in
their description. `cargo xtask quality` runs `cargo-semver-checks` against the latest
`vX.Y.Z` tag (the last stable release); pre-release tags such as `v0.1.0-alpha.1` are not
baselines, so it is skipped, with that reason, until the first `vX.Y.Z` release (0.1.0).

### Deprecation

Before removing a public item, mark it `#[deprecated(since = "0.y.0", note = "use X instead")]`
for at least one minor release, and point to the replacement. Pre-1.0 we may skip this for
items that have never been published, and pre-releases may remove items without a
deprecation period.

## Wire contract

Everything that crosses a process boundary (HTTP API, streamed events, stored records,
traces) is specified in [`spec/`](../../spec), generated from the Rust types in
`krusta-core` ([RFC 0001](../rfcs/0001-architecture-and-contracts.md)).

- Wire types derive `Serialize`, `Deserialize` and `JsonSchema`. After changing one, run
  `cargo xtask schema` and commit `spec/schemas/`. Never edit `spec/schemas/` by hand.
- Fields are `snake_case`; tagged unions use a `type` field; timestamps are integer
  milliseconds (trace nanoseconds as decimal strings). Enums that will grow have a
  `#[serde(other)]` fallback variant. No Rust-specific shapes: the format must work from Go
  and TypeScript.
- Within `v1`, changes are additive only: new optional fields, new enum variants. Anything
  else needs an RFC and a new API version.

## Minimum supported Rust version

The MSRV is declared in the workspace `Cargo.toml` (`rust-version`) and in `clippy.toml`,
and tested in CI. Raising it is a minor-version change, needs a reason (a language or
library feature we use), and updates every place that names it: the workspace
`Cargo.toml`, `clippy.toml`, the README, `CONTRIBUTING.md` and RFC 0002. A crate behind an
optional feature may declare a higher `rust-version` when a dependency requires it (today
`krusta-model-rig`, because of `rig-core`, and `krusta-laravel`, because of
`laravel-rust`), with a comment that says why.

`cargo xtask msrv` checks every package with the version it declares, and the MSRV job in
`.github/workflows/ci.yml` runs it on every pull request. It reads `rust-version` from
`cargo metadata`, so new crates and features need no list to be updated. Each feature is
built with the highest version among its package and the workspace crates it turns on (the
`rig` feature of `krusta` with 1.97.1, for example). `--install` makes `rustup` install the
missing toolchains.

## Cargo features

- Every backend and model provider lives in its own crate (`krusta-<name>`) behind a Cargo
  feature of `krusta`. The core compiles without database drivers or cloud SDKs.
- Features are additive: enabling one never removes or changes behaviour of another.
- Every feature combination must build. CI checks the combinations it lists today; a full
  feature-powerset check (`cargo hack`) is planned for phase 1.
- Backends never depend on other backends.

## Dependencies

- Adding a dependency needs approval in the issue or pull request: say what it does, why
  the standard library or an existing dependency is not enough, and check its licence and
  maintenance. `krusta-core` stays minimal.
- Shared versions are declared once in `[workspace.dependencies]`.
- `cargo-deny` checks licences, advisories and sources; `cargo-machete` finds unused
  dependencies. Both run in `cargo xtask quality`.
- Do not put a dependency's types in our public API unless it is a deliberate choice (for
  example `serde_json::Value` for JSON, or `futures` streams). A third-party type in the API
  ties our semver to theirs.

## Releases

Releases are cut by maintainers from `main`. A release updates the workspace version,
writes the changelog from merged pull requests (grouped by `type:*` label, breaking changes
first), publishes the crates in dependency order and tags `vX.Y.Z` (`vX.Y.Z-alpha.N` for a
pre-release). The step-by-step checklist is in [Releasing](releasing.md).
