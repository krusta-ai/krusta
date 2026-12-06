# AGENTS.md

Instructions for coding agents (and humans) working in this repository. Keep it short and
concrete: every rule here should change what an agent does. Review it when a new model
generation arrives and delete rules the model already follows on its own.

## The one command

```sh
cargo xtask quality --json
```

Runs every gate (Studio UI checks, OpenAPI lint, fmt, clippy, tests + doctests, rustdoc,
schema drift, error sources (rule 31), Krusta lints (rules 12 and 13, `lints/`), cargo-deny, cargo-machete, each feature alone with cargo-hack, cargo-semver-checks
against the latest `vX.Y.Z` tag once one exists) and prints a JSON report: `{"version":1,"ok":bool,"checks":[{"name","status","blocking","command","duration_ms","output"?}]}`
(`output`, the last lines of the tool's output, appears only when a check fails or is skipped).
Run it before saying a change is done. `ok: false` means not done. CI runs it with `--strict`.

Other commands: `cargo xtask schema` (regenerate `spec/schemas/` after changing a wire type),
`cargo test -p <crate>` (fast loop), `cargo xtask metrics --json` (coverage, complexity,
hotspots; guidance only, never fails; report shape in `xtask/src/metrics.rs`),
`cargo xtask msrv --install` (build each crate with the `rust-version` it declares).

## Rules

### Process
1. Read the relevant RFC in `docs/rfcs/` before changing a public type or trait. If the
   change contradicts an Accepted RFC, stop and propose an RFC change instead (for a
   Proposed RFC, see rule 36).
2. Types first: for a new area, write the structs, enums, traits and errors (with docs)
   and get them reviewed before writing logic.
3. Small PRs: one concern each. Behaviour parity first, improvements in a separate PR.
4. Every behaviour change comes with a test that fails without it. Prove correctness by
   running tests, not by asking for a review.
5. Do not add a dependency without approval. Say why, and why the standard library or an
   existing dependency is not enough. `krusta-core` stays minimal.
6. Ask before trading readability for performance, and bring a `criterion` benchmark.
7. Do not chase rare edge cases that no requirement mentions. Note them as open questions.

### Rust style (details: RFC 0002)
8. Closed sets are `enum`s with exhaustive `match`, never `String` or `bool` flags.
9. Ids and validated values are newtypes built through `TryFrom`; never pass raw strings
   where a newtype exists.
10. Return `krusta_core::Result<T>`; build errors with `Error::invalid_input`,
    `Error::not_found`, `Error::conflict`, `Error::backend`, ... Never `unwrap`, `expect`
    or `panic!` outside tests.
11. Storage reads return `Result<Option<T>>`; absence is not an error.
12. Public types are `Send + Sync` (a builder that is moved, never shared, may be only
    `Send`) and public futures `Send`; async traits meant for `dyn` use `#[async_trait]`.
13. No blocking I/O inside `async fn`; use `tokio::task::spawn_blocking`. That includes
    `std::fs`, `rust-embed` in debug builds without `debug-embed`, and a `Drop` that does
    I/O (closing a database) on a runtime thread. Long CPU work also moves off the runtime,
    and never runs while holding a `std::sync::Mutex`.
14. Prefer iterators (`filter`, `map`, `collect`) when they make code shorter and clearer.
    They are zero-cost in Rust.
15. Validate early and return early with `?`. No state changes on invalid input.
16. Every public item has a doc comment; public examples are doctests that compile and run.

### Contracts (details: RFC 0001)
17. Wire types live in `krusta-core` and derive `Serialize`, `Deserialize`, `JsonSchema`.
    After changing one, run `cargo xtask schema` and commit `spec/schemas/`.
18. Never edit `spec/schemas/` by hand.
19. Wire format: `snake_case` fields, tagged unions with a `type` field, timestamps as
    integer milliseconds (trace nanoseconds as decimal strings). Enums that will grow get
    a `#[serde(other)]` fallback variant. No Rust-specific shapes (they must work from Go and TypeScript).
20. Within `v1` only additive changes: new optional fields, new enum variants. Anything
    else needs an RFC.

### Connectors (details: RFC 0003)
21. A new backend lives in its own crate (`krusta-<name>`) behind a Cargo feature of
    `krusta`, and its tests call the matching `krusta_testkit::<trait>::run_all`.
22. Contract rules are written in the trait's rustdoc. If a backend cannot follow one,
    return `ErrorCode::Unsupported`; never silently differ.
23. Backends must not depend on other backends.

### Metrics
24. Clippy complexity warnings (`cognitive_complexity`, `too_many_lines`) are guidance.
    Do not split a function just to silence a number; do split one that is hard to read.
25. When refactoring, start with dead code and the most complex, most changed files:
    `cargo xtask metrics` lists them under `hotspots` (file cognitive complexity times the
    commits that touched it), next to the 20 most complex functions and test coverage. CI
    uploads the report as the `metrics-report` artifact.

### Workflow (details: CONTRIBUTING.md, docs/contributing/)
26. Branches are `<type>/<issue>-<short-description>` with `type` in `feat`, `fix`,
    `refactor`, `style`, `perf`, `test`, `docs`, `chore`. The issue number is required: open
    the issue first. No personal or tool prefixes. CI checks the name
    (`.github/scripts/check-branch-name.sh`).
27. Commit subjects and PR titles are `<crate or area>: <imperative summary>`. PR bodies
    use the template and say `Fixes #N`. PRs are squash-merged after review and green CI.
28. Every issue and PR has exactly one `type:*` label and the `crate:*` or `area:*` labels it
    touches; issues also get one `priority:p0..p3`. Labels are defined in
    `.github/labels.json`; never create one ad hoc.
29. Issues stand on their own: title `<crate or area>: <summary>`, body with Problem,
    Location and Suggested fix. Security problems go through `SECURITY.md`, not issues.

### Robustness (details: docs/contributing/rust-style.md)
30. Every call that leaves the process has a timeout and a size limit: HTTP clients set
    `connect_timeout` and a request `timeout`, pools set wait and create timeouts, response
    bodies are read with a cap. Streams (SSE, long runs) use an idle or read timeout and a
    per-event cap instead of a total one. Document the defaults on the builder.
31. Pick the `ErrorCode` by who is at fault: `invalid_input` only for the caller's input;
    data read back from storage or a connector backend's API that fails to parse is
    `backend` (`model` for model providers, `tool` for tools). Map it explicitly: `?` on a
    `serde_json::Error` gives `invalid_input`. A call that runs out of time is `timeout`;
    our own bugs are `internal`. Always attach the cause with `Error::backend(err)` or
    `.with_source(err)`; never pass a formatted string as the source in place of the
    error itself (with no underlying error, use `Error::new(code, message)`).
32. Normalize and validate a value once, in one place (its newtype or the builder), and
    keep the normalized value. Never clamp or correct invalid settings silently: `build()`
    returns `invalid_input`. Reuse existing validators (`ToolName`, ...) instead of copying.
33. Code is cancel-safe: if dropping the future would skip cleanup (remote sessions,
    child processes, temporary files), run the work in a spawned task that is not aborted
    with its caller, or use a guard whose `Drop` spawns the cleanup on
    `Handle::try_current()` (or `kill_on_drop` for
    child processes), and test dropping it mid-flight. A cleanup error never hides the
    main error.
34. Logic that several backends need (cursors, paging, decoding stored ids) lives in
    `krusta-core`, never copied between crates. Only small, dependency-free helpers qualify
    (rule 5 still keeps `krusta-core` minimal).
35. Every public type implements `Debug`. A lint exception is
    `#[expect(lint, reason = "...")]`; `#[allow(lint, reason = "...")]` only where the lint
    fires under some features, cfgs or targets but not others, and in macro output. Shared
    handles (agents, clients, servers, stores) get compile-time `Send + Sync` assertions,
    and the futures of their main `async fn`s get `Send` ones (futures from
    `#[async_trait]` are not `Sync`).
36. When code deliberately differs from a trait's contract rustdoc or a `Proposed` RFC,
    update it in the same PR. An `Accepted` RFC changes first, in its own PR (rule 1).

## Layout

- `crates/krusta`: facade users depend on. Re-exports only.
- `crates/krusta-core`: contracts (wire types, errors, connector traits, memory backends).
- `crates/krusta-testkit`: conformance suites.
- `crates/krusta-cli`: the `krusta` command (`new`, `dev`, `build`; RFC 0005). Templates in `templates/`.
- `examples/`: runnable examples on the public API, tested in CI (`examples/README.md`).
- `spec/`: language-neutral contract (JSON Schema, OpenAPI).
- `xtask/`: repository automation.
- `docs/rfcs/`: design decisions.
- `docs/contributing/`: Rust style guide, library policy, labels.
