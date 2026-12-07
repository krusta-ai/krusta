# krusta_lints

Krusta's own lints, run with [dylint](https://github.com/trailofbits/dylint). They check
rules from [`AGENTS.md`](../AGENTS.md) that clippy cannot:

| Lint | Rule | Flags |
| --- | --- | --- |
| `blocking_io_in_async` | 13 | `std::fs` functions and `File`, the filesystem methods of `Path` and `PathBuf` (`exists`, `is_file`, `metadata`, `canonicalize`, `read_dir`, ...), `std::thread::sleep` and blocking `std::net` calls that run on the async task: in an `async fn`, `async` block or closure, or a plain closure defined there. A closure passed straight to `spawn_blocking`, `block_in_place` or `std::thread::spawn` is not flagged; one stored in a variable first is (write it inline). |
| `public_type_not_send_sync` | 12 | An exported struct, enum or union without type parameters that is not `Send + Sync`. A type named `...Builder` only needs `Send`. |

`cargo xtask quality` runs them as the `lints` check, on library and binary code (tests may
block in their setup), and fails on any finding. To run them by hand:

```sh
cargo install cargo-dylint dylint-link --locked
cargo dylint --all -- --workspace --all-features
```

Fix the code rather than silencing a lint. When an exception is right, plain builds do not
know these lints, so write it as:

```rust
#[cfg_attr(dylint_lib = "krusta_lints", expect(blocking_io_in_async, reason = "..."))]
```

The workspace declares the `dylint_lib` cfg, so `unexpected_cfgs` stays quiet.

The crate builds with the nightly pinned in `rust-toolchain.toml`, which must match the
`clippy_utils` revision in `Cargo.toml`: update both together. UI tests live in `ui/`; run
them with `cargo test` from this directory, and `cargo fmt` and `cargo clippy` there as well.
