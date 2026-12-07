# RFC 0002: Rust API style

- Status: Proposed
- Phase: 0

## Summary

Krusta takes its shape from Rust: it should read like a crate
from the Tokio, Axum and Serde authors. The [Rust API Guidelines](https://rust-lang.github.io/api-guidelines/)
are the reference; this RFC lists the decisions specific to Krusta. Reviews check code
against it, and `AGENTS.md` summarizes it for coding agents.

## Rules

### Types

1. **Closed sets are enums, never strings or booleans.** `Role`, `RunStatus`,
   `FinishReason`, `ErrorCode`. `match` on them is exhaustive, so adding a variant shows every
   place to update.
2. **`#[non_exhaustive]` only on public enums that will grow** (`ContentPart`, `RunEvent`,
   `MediaSource`, `ErrorCode`, `FinishReason`, `SpanKind`). Not on `RunStatus` or `Role`, where a new
   variant must break code on purpose. Growing enums that travel on the wire also get a
   `#[serde(other)]` fallback variant (`Unknown`, or the existing `Other`/`Custom`), so a
   reader built against an older version accepts values added later. Closed enums
   (`RunStatus`, `Role`) have no fallback: a new value there is a `v2` change.
   Wire structs that will grow fields (`AgentInfo`, `CreateRunRequest`, `ModelSettings`) are
   `#[non_exhaustive]` too, with a constructor for the required fields and `with_*` setters
   for the optional ones, so a new optional field is not a breaking change in Rust.
3. **Parse, don't validate.** Identifiers and names are newtypes (`ThreadId`, `ToolName`)
   built only through `TryFrom`/`FromStr`/Serde, which validate. Code that receives one never
   re-checks it. Literals known at compile time use `const fn` constructors
   (`ToolName::from_static`) so mistakes are compile errors.
4. **State machines own their transitions.** `Run`'s `status` and `error` fields are
   private: `Run::transition` and `Run::fail` are the only ways to change them, and they
   refuse illegal moves without changing anything. Deserialization rejects inconsistent
   records (`error` set exactly when the status is `failed`).
5. **Wire types are plain data** with `Serialize`, `Deserialize`, `JsonSchema`, public
   fields (except fields guarded by an invariant, as in rule 4), and constructors for the common case (`Message::user`, `Thread::new`,
   `Run::for_agent`).

### Errors

6. **One error type**: `krusta::Error`, with a stable `ErrorCode`, a message and an optional
   `source`. `krusta::Result<T>` everywhere.
7. **No panics in library code.** `unwrap`, `expect`, `panic!`, `todo!`, `unimplemented!`
   are denied by clippy outside tests. The only exception is `const fn` assertions that run
   at compile time.
8. **Absence is not an error in storage.** `get_*` returns `Result<Option<T>>`; the layer
   above decides whether `None` means `not_found`.

### Async

9. **Tokio** is the runtime; public types are `Send + Sync` and public futures are `Send` so they work in
   multi-threaded runtimes and Axum handlers.
10. **Streams are `futures::Stream`** (`BoxStream<'static, Result<T>>` at trait boundaries).
    One deliberate exception at a trait boundary: `AgentRunner::start` and `resume` return
    `Result<BoxStream<'static, RunEvent>>`, without a `Result` per item. A failure during a
    run is part of the run's history, so it travels as the terminal
    `RunFinished { status: failed, error }` event and is stored and replayed like any other
    event; only a run that cannot begin is an `Err` from `start` or `resume`.
11. **Traits meant for `dyn` use `#[async_trait]`.** Native `async fn` in traits (Rust 1.75)
    is not object-safe yet, and pluggable backends need `Arc<dyn Store>`. We move to native
    syntax when `dyn` support lands; the change is source-compatible for implementers who
    use the `async_trait` attribute re-exported by Krusta.
12. **No blocking I/O in async functions.** Use `tokio::task::spawn_blocking` when needed.
    (A dylint rule will enforce this in phase 1.)

### Construction and extension

13. **Builders** for anything with more than two optional settings, ending in
    `build() -> Result<T>` so invalid configuration is an error, not a panic.
14. **Extension by traits.** New backends implement a connector trait in their own crate.
    Typed convenience lives in *extension traits* with blanket impls (`CacheExt`), so
    implementers write only the minimal methods.
15. **Typed first, dynamic second.** `TypedTool` (typed input/output, schema derived) is the
    main path; `Tool` (JSON in, JSON out) exists for runtime-defined tools such as MCP.
16. **Macros only where Rust already uses them.** `#[tool]` will be optional sugar for a
    `TypedTool` impl, like `#[tokio::main]`. Everything a macro generates can be written by
    hand.

### Crate hygiene

17. **Features for backends and providers.** The core compiles without Postgres, Redis or
    cloud SDKs. Every feature combination must build (`cargo hack` from phase 1).
18. **Every public item is documented** (`missing_docs` lint) and every public example is a
    doctest.
19. **MSRV is declared** (`rust-version = "1.89"`, edition 2024) and tested in CI.
20. **Semver is respected** (`cargo-semver-checks` once crates are published).
21. **`krusta` is the only crate users import.** Internal crates can be split or merged
    without breaking users.

## Alternatives considered

- **Configuration objects (TypeScript style)** like `Agent::new(AgentConfig { .. })`:
  rejected in favour of builders, which allow defaults, validation and future fields
  without breaking changes.
- **`anyhow::Error` in the public API**: rejected; callers could not branch on the kind of
  failure. `anyhow` is fine inside applications and examples.
- **Native `async fn` in traits + `trait_variant`**: rejected until `dyn` works without
  boxing helpers in every backend.
