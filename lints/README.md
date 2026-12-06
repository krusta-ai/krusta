# krusta_lints

Krusta's own lints, run with [dylint](https://github.com/trailofbits/dylint). They check
rules from [`AGENTS.md`](../AGENTS.md) that clippy cannot:

| Lint | Rule | Flags |
| --- | --- | --- |
| `blocking_io_in_async` | 13 | `std::fs` functions and `File`, `std::thread::sleep` and blocking `std::net` calls inside an `async fn` or `async` block. A closure, such as the one given to `tokio::task::spawn_blocking`, is not flagged. |
| `public_type_not_send_sync` | 12 | An exported, non-generic struct, enum or union that is not `Send + Sync`. A type named `...Builder` only needs `Send`. |

`cargo xtask quality` runs them as the `lints` check, on library and binary code (tests may
block in their setup), and fails on any finding. To run them by hand:

```sh
cargo install cargo-dylint dylint-link --locked
cargo dylint --all -- --workspace --all-features
```

The crate builds with the nightly pinned in `rust-toolchain.toml`, which must match the
`clippy_utils` revision in `Cargo.toml`: update both together. UI tests live in `ui/`; run
them with `cargo test` from this directory.
