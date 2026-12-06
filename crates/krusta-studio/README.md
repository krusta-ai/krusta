# krusta-studio

Krusta Studio, the web UI for agents, runs and traces, embedded in the Rust binary.

The single-page app lives in `ui/` at the repository root. Vite builds it into
`crates/krusta-studio/assets/` (gitignored), and this crate embeds that folder with
`rust-embed` and serves it under `/studio` as an `axum::Router`:

```rust,ignore
let app = axum::Router::new()
    .nest("/v1", api)
    .merge(krusta_studio::router());
```

Build the UI first:

```sh
cargo xtask studio        # pnpm install --frozen-lockfile && pnpm --dir ui build
```

Without a build the crate still compiles, and `/studio/` answers `503` with a page that
explains how to build the UI.

In debug builds `rust-embed` reads `assets/` from disk at request time, so a rebuilt UI
shows up without recompiling Rust. Release builds embed the files in the binary.
