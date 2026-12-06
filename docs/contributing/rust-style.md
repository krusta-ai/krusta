# Rust style guide

How Rust is written in Krusta. The goal is code that reads like a crate from the Tokio, Axum
and Serde authors: idiomatic, boring in the good sense, and easy to review.

The binding decisions are in [RFC 0002](../rfcs/0002-rust-api-style.md) and summarized as
rules in [`AGENTS.md`](../../AGENTS.md). This page explains them with examples and adds the
everyday idioms reviewers look for. The general reference is the
[Rust API Guidelines](https://rust-lang.github.io/api-guidelines/). When this page and an
RFC disagree, the RFC wins.

Most of these rules are enforced by tools (`rustfmt`, the clippy lints in the workspace
`Cargo.toml`, `cargo xtask quality`). The rest are checked in review.

## Formatting and lints

- `rustfmt` decides formatting (`rustfmt.toml`: edition 2024, width 100). Do not fight it
  or add `#[rustfmt::skip]` without a comment saying why.
- Clippy runs with `pedantic` as warnings and a few lints denied (see `[workspace.lints]`).
  CI treats warnings as errors. Fix the code rather than adding `#[allow(...)]`; when an
  allow is right, put it on the smallest item and add a comment with the reason, or use
  `#[expect(lint, reason = "...")]` so it is removed when no longer needed. Use `#[allow]`
  only in macro output, where the lint may or may not fire.
- `unsafe` is forbidden in the workspace.
- Complexity lints (`cognitive_complexity`, `too_many_lines`) are guidance. Split a function
  because it is hard to read, not to silence a number.

## Types model the domain

**Closed sets are enums, never strings or booleans.** `match` on them without a wildcard
arm, so adding a variant shows every place to update. (Outside the defining crate, a
`#[non_exhaustive]` enum such as `ErrorCode` needs a `_` arm; keep it as small as possible.)

```rust
// No
fn finish(status: &str, failed: bool) { /* "completed", "cancelled", ... */ }

// Yes
pub enum RunStatus { Pending, Running, Suspended, Completed, Failed, Cancelled }

fn finish(status: RunStatus) {
    match status {
        RunStatus::Completed => {}
        RunStatus::Failed => {}
        RunStatus::Pending | RunStatus::Running | RunStatus::Suspended => {}
        RunStatus::Cancelled => {}
    }
}
```

Public enums that will grow are `#[non_exhaustive]`, and wire enums that will grow also get
a `#[serde(other)]` fallback variant (RFC 0002, rule 2).

**Parse, don't validate.** Ids and validated values are newtypes built through `TryFrom`,
`FromStr` or Serde. Once you hold a `ToolName`, it is valid; never re-check it, and never
pass a raw `String` where a newtype exists.

```rust
let name = ToolName::try_from(input)?;        // validates once
const SEARCH: ToolName = ToolName::from_static("search"); // checked at compile time
```

**Make illegal states unrepresentable.** Fields guarded by an invariant are private and
change only through methods that refuse illegal moves (`Run::transition`, `Run::fail`).
Prefer an enum with data over a struct with optional fields that must be set together.

## Errors

- Return `krusta_core::Result<T>` from fallible functions. Build errors with the
  constructors: `Error::invalid_input`, `Error::not_found`, `Error::conflict`,
  `Error::backend`, `Error::unsupported`. Keep the cause with `.with_source(err)`.
- Pick the code by who is at fault, because callers and HTTP clients branch on it:

  | Situation | Code |
  |---|---|
  | The caller's input is invalid (arguments, request body, config) | `invalid_input` |
  | Data read back from storage or a remote API does not parse | `backend` |
  | A database, network or remote service fails | `backend` |
  | Address already in use, duplicate id | `conflict` |
  | A tool or command we run fails in a way the user did not cause | `internal` or `tool` |

- Never format an error into text. The source is how reporters show the chain, and
  formatting it loses the original type:

  ```rust
  // No: the real error is gone, and the message is printed twice.
  .map_err(|e| Error::backend(format!("decode thread: {e}")))?;

  // Yes
  .map_err(Error::backend)?;
  // Yes, with context
  .map_err(|e| Error::new(ErrorCode::Backend, "decode thread").with_source(e))?;
  ```
- Propagate with `?`. Map foreign errors once, at the boundary
  (`.map_err(Error::backend)?`), not in every caller.
- No `unwrap`, `expect`, `panic!`, `todo!` or `unimplemented!` outside tests. If a value
  "cannot" be missing, encode that in the type instead. The one exception is an assertion
  in a `const fn` that runs at compile time, like `ToolName::from_static`.
- Storage reads return `Result<Option<T>>`. Absence is not an error; the caller decides.
- Error messages are lowercase, without a trailing period, and say what was wrong with the
  input: `tool name must not be empty`, not `Error!`.

```rust
pub async fn load(store: &dyn Store, id: &ThreadId) -> Result<Thread> {
    store
        .get_thread(id)
        .await?
        .ok_or_else(|| Error::not_found("thread", id))
}
```

## Validate early, return early

Check inputs at the top and return with `?` before changing any state (including side
effects such as rate limiting or pruning). Prefer `let ... else` and early returns to
nested `if`/`match`.

Normalize and validate a value once, in one place: its newtype's `TryFrom`, or the
builder's `build()`. Store the normalized value, so every later comparison sees the same
thing (trimming a token for the emptiness check but hashing the untrimmed value is a bug).
Never "fix" invalid settings silently: a zero where zero makes no sense is an
`invalid_input` error from `build()`, not a quiet clamp to 1. When a validator already
exists (`ToolName`, `AgentId`, a shared file reader in `krusta-core`), call it; do not
write a second copy that drifts.

```rust
let Some(tool) = self.tools.get(&call.name) else {
    return Err(Error::not_found("tool", &call.name));
};
```

## Ownership and borrowing

- Take the most general borrowed form in arguments: `&str` not `&String`, `&[T]` not
  `&Vec<T>`, `&Path` not `&PathBuf`. Take `impl Into<String>` when the function stores the
  value anyway, so callers can pass either a `&str` or a `String` without an extra copy.
- Return owned values (`String`, `Vec<T>`) or borrows tied to `&self`; do not return
  references to temporaries through clever lifetimes.
- Do not `clone()` to make the borrow checker quiet. First try borrowing, moving, or
  restructuring the code. Cloning an `Arc` is fine and cheap; say `Arc::clone(&x)` when it
  helps the reader see that only a pointer is copied.
- Shared state across tasks is `Arc<T>`; mutable shared state is `Arc<Mutex<T>>` or
  `Arc<RwLock<T>>`. Never hold a `std::sync` lock across an `.await`.

## Iterators and combinators

Use iterator chains when they make the code shorter and clearer; they compile to the same
loops. Use a `for` loop when the body has side effects, early returns or `?` that would make
a chain awkward.

```rust
let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect(); // specs: &[ToolSpec]
let total: u64 = usage.iter().map(|u| u.output_tokens).sum();
```

On `Option` and `Result`, prefer `map`, `and_then`, `ok_or_else`, `unwrap_or_default` and
`?` over manual `match` when the intent is a simple transformation. Use the `_else`
variants when the default is computed, so it is only computed when needed.

## Traits and generics

- Implement the standard traits users expect: `Debug` on every public type (write it by
  hand with `finish_non_exhaustive()` when a field cannot or should not be printed, such as
  a secret or a lock), plus `Clone`,
  `PartialEq`, `Eq`, `Hash`, `Default`, `Display` where they make sense. Conversions are
  `From`/`TryFrom`, never ad-hoc `to_x` functions for the same job.
- Accept `impl Trait` in argument position for simple generic inputs; use named generics
  with `where` clauses when the bounds are long or the type appears twice.
- Use `dyn Trait` (behind `Arc`) for pluggable backends chosen at runtime. Async traits
  meant for `dyn` use `#[async_trait]` (RFC 0002, rule 11).
- Put convenience methods in an extension trait with a blanket impl (`CacheExt`), so
  implementers write only the minimal methods.

## Construction

- More than two optional settings means a builder that ends in `build() -> Result<T>`.
- Simple constructors are `new`; named constructors say what they build
  (`Message::user`, `Run::for_agent`).
- Do not use public configuration structs with every field public as the main API; they
  cannot grow without breaking users.

## Async

- Tokio is the runtime. Public futures and types are `Send + Sync`.
- No blocking I/O or long CPU work inside `async fn`: use `tokio::task::spawn_blocking`.
  Watch for the hidden cases: `std::fs` in a handler, crates that read files lazily in
  debug builds (`rust-embed` without `debug-embed`), heavy work while holding a
  `std::sync::Mutex`, and a `Drop` that does I/O (closing a database) on a runtime thread.
  Never hold a `std::sync` lock across an `.await`.
- Streams at trait boundaries are `BoxStream<'static, Result<T>>`, or a stream of events
  that carry their own errors (like `RunEvent`).
- Make cancellation safe: a future can be dropped at any `.await` (a timeout, a cancelled
  run, a closed connection). It must not leave state half-written or resources behind. Do
  the fallible work first, then commit the state change. When cleanup must run (deleting a
  remote session, killing a child process), move the work into `tokio::spawn` and await
  the handle, or use a guard whose `Drop` does the cleanup, and add a test that drops the
  future mid-flight.
- A cleanup error never hides the main error: return the operation's error first.
- Keep the `JoinHandle` of every task you spawn and abort it when its owner returns.

## Calls that leave the process

Every call to a network service, database or child process can hang or return too much.

- HTTP clients set `timeout` and `connect_timeout`; connection pools set wait and create
  timeouts. Document the defaults on the builder and let users change them.
- Read response bodies with a size cap, never into an unbounded buffer.
- Share one client or pool per backend instead of building a new one per call.
- Validate values before they go into URLs, host names or queries; encode path segments.
- Do the whole read-check-write sequence atomically (one SQL transaction, one Lua script)
  when another caller could change the data in between.

## Sharing code between backends

Backends never depend on each other, so logic that several of them need (cursor encoding,
paging, decoding stored ids, file-size limits) lives in `krusta-core` and is called from
each backend. A helper copied into a second crate is a bug waiting to drift.

## Naming

Follow the [Rust naming conventions](https://rust-lang.github.io/api-guidelines/naming.html):

- Types and traits `UpperCamelCase`; functions, methods, modules `snake_case`; constants
  `SCREAMING_SNAKE_CASE`.
- Getters have no `get_` prefix (`fn name(&self)`), except storage reads where `get_*`
  mirrors the connector trait.
- Conversions: `as_*` is free and borrows, `to_*` is expensive or allocates, `into_*`
  consumes `self`.
- Booleans read as questions: `is_retryable`, `has_tools`.
- Acronyms are words: `HttpServer`, `McpClient`, not `HTTPServer`.

## Modules and visibility

- One module per concept. A module with children is `foo.rs` plus a `foo/` directory, not
  `foo/mod.rs` (test helpers in `tests/common/mod.rs` are the usual exception).
- Default to private. Use `pub(crate)` for crate internals; `unreachable_pub` warns when an
  item is `pub` but cannot be reached from outside.
- Users import only the `krusta` facade. Internal crates re-export through it.

## Documentation

- When the code deliberately differs from its RFC or from a trait's contract rustdoc,
  update the RFC or the rustdoc in the same pull request.

- Every public item has a doc comment (`missing_docs`). The first line is one sentence that
  says what the item is or does; details follow after a blank line.
- Document panics (there should be none), errors that callers can act on, and invariants.
- Examples are doctests that compile and run. Hide setup lines with `#` instead of using
  `no_run` or `ignore`, unless the example needs the network or a service.
- Comments explain *why*. If a comment explains *what*, try a better name first.

## Tests

- Public types and the futures returned by public `async fn`s have a compile-time
  `Send + Sync` assertion, so a refactor cannot lose it silently:

  ```rust
  const _: () = {
      const fn assert_send_sync<T: Send + Sync>() {}
      assert_send_sync::<Agent>();
  };
  ```
- Unit tests live next to the code in `#[cfg(test)] mod tests`; integration tests in the
  crate's `tests/` directory.
- Every bug fix comes with a test that fails before the fix.
- Name tests after the behaviour: `rejects_empty_tool_name`, not `test1`.
- Backends run the shared conformance suite: `krusta_testkit::<trait>::run_all`.
- `unwrap` and `expect` are fine in tests; an `expect("why")` message helps when one fails.
- Tests do not depend on wall-clock timing or on the order other tests run in.

## Dependencies and performance

- Do not add a dependency without asking in the issue first (see the
  [library policy](library-policy.md#dependencies)).
- Readability comes first. A change that trades readability for speed needs a `criterion`
  benchmark showing the gain.
