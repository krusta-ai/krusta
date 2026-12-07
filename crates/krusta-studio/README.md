# krusta-studio

Krusta Studio, the web UI for agents, runs and traces, embedded in the Rust binary.

The single-page app lives in `ui/` at the repository root. Vite builds it into
`crates/krusta-studio/assets/` (gitignored), and this crate embeds that folder with
`rust-embed` and serves it, by default under `/studio`, as an `axum::Router`:

```rust,ignore
let app = axum::Router::new()
    .nest("/v1", api)
    .merge(krusta_studio::router());
```

`Studio::builder()` changes the defaults: another base path (`/tools/studio` behind a
proxy, or `/`), one or more remote Krusta servers (each must allow the Studio's origin in
its CORS settings), and the built files from a CDN:

```rust,ignore
let studio = krusta_studio::Studio::builder()
    .base_path("/")
    .server_url("https://agents.example.com")
    .asset_url("https://cdn.example.com/krusta-studio/0.1.0")
    .build()?;
let app: axum::Router = studio.router();
```

Build the UI first:

```sh
cargo xtask studio        # pnpm install --frozen-lockfile && pnpm --dir ui build
```

Without a build the crate still compiles, and `/studio/` answers `503` with a page that
explains how to build the UI. `krusta_studio::ui_built()` tells a program so at startup
(`krusta studio` and `krusta dev` print `NOT_BUILT_HINT`), and `KRUSTA_STUDIO_REQUIRE_UI=1`
turns a missing UI into a build error, for release builds.

`cargo install --git` and Git dependencies on krusta build without the UI, because the
built files are not in the repository. Build from a checkout after `cargo xtask studio`
instead. Published crates include the built UI: the release steps require it.

In debug builds `rust-embed` reads `assets/` from disk at request time, so a rebuilt UI
shows up without recompiling Rust. Release builds embed the files in the binary.
