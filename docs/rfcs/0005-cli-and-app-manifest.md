# RFC 0005: CLI (`krusta new | dev | build | studio | traces | observe`), project file and app manifest

- Status: Proposed
- Phase: 1

## Summary

A Krusta app is a normal Cargo binary plus a project file, `krusta.json`, that declares its
agents and points to Markdown files with their instructions. A new crate, `krusta-cli`,
ships the `krusta` binary with four commands:

- `krusta new <name>` writes a project from a template.
- `krusta dev` builds and runs the app, serves Studio, and reloads on change. Changes to
  `krusta.json` or instructions files restart the already built binary: no recompilation.
- `krusta build` produces a release bundle: the binary, `krusta.json`, the instructions
  files and `krusta-manifest.json`, whose JSON Schema is part of the `v1` contract.
- `krusta studio` serves Studio on its own, for one or more remote Krusta servers.

## Motivation

The compile step is the main cost of iterating on an agent in Rust: a change to a prompt
should not wait for `rustc`. Moving what changes most often (instructions, which model
answers) to data files makes the common edit a restart of an existing binary, which takes
milliseconds. Everything that needs types (tools, memory, routes) stays in Rust.

The manifest gives Krusta Cloud (and any other deployer) a language-neutral description of
a bundle, generated from Rust types like every other contract (RFC 0001).

## Design

### Contract between the CLI and the app

The CLI never links against the app. It talks to it through the environment, so any
binary that follows these rules works with `krusta dev`, including one that does not use
the Krusta server:

| Variable | Set by | Meaning |
|---|---|---|
| `KRUSTA_MODE` | `krusta dev` | `dev` turns on dev-only features (Studio at `/studio`, verbose errors). Any other value, or none, is production. |
| `KRUSTA_ADDR` | `krusta dev`, deployer | Address to serve on. Default `127.0.0.1:4111`. |
| `KRUSTA_PROJECT_DIR` | `krusta dev` | Directory that holds `krusta.json`. |

Readiness: the CLI polls `GET /v1/health` (OpenAPI v1) until it answers 200. The server
reads `KRUSTA_ADDR` in `Server::serve_from_env()` (server RFC, in progress).

### Types (`krusta_core::app`)

```rust
pub const CONFIG_FILE: &str = "krusta.json";
pub const MANIFEST_FILE: &str = "krusta-manifest.json";
pub const ENV_MODE: &str = "KRUSTA_MODE";
pub const ENV_ADDR: &str = "KRUSTA_ADDR";
pub const ENV_PROJECT_DIR: &str = "KRUSTA_PROJECT_DIR";
pub const DEFAULT_ADDR: &str = "127.0.0.1:4111";
pub const MAX_FILE_LEN: u64 = 1024 * 1024;

pub enum RunMode { Dev, Production }          // from_env(), parse(Option<&str>), as_str()

pub struct AppName(String);                   // ^[a-z][a-z0-9_-]{0,63}$, TryFrom
pub struct ProjectPath(String);               // relative, `/`-separated, lexically inside the root
pub struct Sha256Hex(String);                 // ^[0-9a-f]{64}$

/// krusta.json. Unknown fields are ignored; agent ids are unique (checked on deserialize).
pub struct AppConfig {
    pub name: AppName,
    agents: Vec<AgentConfig>,                 // private: read with agents(), add with add_agent()
}

pub struct AgentConfig {
    pub id: AgentId,
    pub description: Option<String>,
    pub model: Option<ModelInfo>,             // { provider, model }
    pub instructions: Option<ProjectPath>,    // Markdown file
}

impl AppConfig {
    pub fn new(name: AppName) -> Self;
    pub fn from_json(json: &str) -> Result<Self>;
    pub fn load(project_dir: &Path) -> Result<Self>;          // blocking, startup only
    pub fn project_dir_from_env() -> Result<PathBuf>;
    pub fn agents(&self) -> &[AgentConfig];
    pub fn agent(&self, id: &AgentId) -> Option<&AgentConfig>;
    pub fn add_agent(&mut self, agent: AgentConfig) -> Result<()>; // conflict on duplicate id
    pub fn to_json_pretty(&self) -> Result<String>;
}

impl AgentConfig {
    pub fn read_instructions(&self, project_dir: &Path) -> Result<Option<String>>;
}

/// krusta-manifest.json, at the root of a bundle.
pub struct AppManifest {
    pub wire_version: String,                 // "v1"
    pub name: AppName,
    pub version: String,                      // app package version
    pub krusta_version: String,               // CLI version
    pub built_at: Timestamp,
    pub target: String,                       // target triple
    pub entrypoint: ProjectPath,              // the binary, inside the bundle
    pub agents: Vec<AgentConfig>,
    pub files: Vec<ManifestFile>,             // sorted by path, manifest excluded
}

impl AppManifest {
    pub fn validate(&self) -> Result<()>;     // v1, sorted, unique, entrypoint listed
}

pub struct ManifestFile {
    pub path: ProjectPath,
    pub sha256: Sha256Hex,
    pub size_bytes: u64,
}
```

`AppConfig` and `AppManifest` are exported to `spec/schemas/`. `ProjectPath` makes it safe
to join a path from a file written by someone else to a root, and keeps bundles portable:
it has 1 to 512 characters, and rejects empty segments (so absolute paths), segments that
end in `.` or a space (so `.` and `..`, and names Windows trims), `\ : * ? " < > |`,
control characters (C0 and C1) and Windows device names (`CON`, `NUL`, `COM1`, ... with
any extension). The check is lexical: symbolic links are not followed, so the CLI checks
that every file it copies into a bundle resolves inside the project. The JSON Schema
pattern has no look-around so Go (RE2) validators accept it; device names are checked in
code only. Files are read with a 1 MiB cap and must be regular files.

How an app uses it (the agent builder is specified in a separate RFC, in progress):

```rust,ignore
let dir = AppConfig::project_dir_from_env()?;
let config = AppConfig::load(&dir)?;
let support = config.agent(&"support".try_into()?).ok_or(...)?;
let agent = Agent::builder(support.id.clone())
    .model(provider_for(support.model.as_ref())?)
    .instructions(support.read_instructions(&dir)?.unwrap_or_default())
    .build()?;
```

### The `krusta` binary (`krusta-cli`)

No async runtime outside `krusta studio`, `krusta traces` and `krusta observe mcp`, and no dependencies beyond
the workspace's (`krusta studio` adds `krusta-studio`, `tokio` and `axum`, see below;
`krusta traces` and `krusta observe mcp`, specified in RFC 0013, add `krusta-client`,
and the second `rmcp` and `schemars`): argument parsing is
hand-written (a few commands and flags), file watching polls modification times every 300 ms, and child
processes use `std::process`. Hashing uses the existing `sha2` workspace dependency.

```text
krusta new <name> [--template basic|mcp|daytona] [--krusta-git | --krusta-path <dir>]
krusta dev [--addr <host:port>] [--open] [--release]
krusta build [--out <dir>] [--target <triple>]
krusta studio [--server <url>]... [--addr <host:port>] [--base-path <path>] [--api-prefix <path>] [--asset-url <url>] [--open]
```

The subcommand name `factory` is reserved for future use.

`krusta dev` loop:

1. `cargo build` (dev profile, JSON messages) to find the binary path.
2. Start the binary with the environment above; wait for `/v1/health`; print the Studio
   URL (`--open` opens it in the browser).
3. Poll every `.rs` file and `Cargo.toml` (outside `target/`), `krusta.json` and every instructions file it lists.
   - Rust sources or `Cargo.toml` changed: rebuild; if the build succeeds, stop the old
     process and start the new one; if it fails, keep the old one running and print the
     errors.
   - Only `krusta.json` or instructions changed: validate `krusta.json`, then restart the
     existing binary. No recompilation.
4. Ctrl-C stops the child and exits.

`krusta build` runs `cargo build --release`, then writes `target/krusta/bundle/` with the
binary, `krusta.json`, the instructions files and `krusta-manifest.json`. Every listed
instructions file must exist, or the build fails.

`krusta new <name>` creates `./<name>` (it refuses an existing directory) from a template
embedded in the binary with `include_str!`:

| Template | Adds | Features of `krusta` |
|---|---|---|
| `basic` | agents from `krusta.json`, served with Studio in dev | `server`, `studio`, `rig` |
| `mcp` | the tools of an MCP server (the filesystem server on `data/`, through `npx`) | + `mcp` |
| `daytona` | code execution and file tools in a Daytona sandbox per thread | + `daytona`, `sandbox` |

Every template builds each agent from `krusta.json` with `providers::from_env(&model)` and
the instructions file, so model and instructions change without recompiling. Outside
`krusta dev` the generated app refuses to start unless `KRUSTA_API_KEY` is set, so a
deployed app never serves an open API by accident. By default the generated `Cargo.toml`
depends on the `krusta` release the CLI belongs to, pinned exactly
(`version = "=<CLI version>"`, as the pre-release policy in
`docs/contributing/library-policy.md` requires), so a new project matches the CLI's
templates. `--krusta-git` depends on the `main` branch of the Git repository instead, and
`--krusta-path` on a local checkout (used by tests and by contributors); the two flags are
exclusive.

### Standalone Studio (`krusta studio`, issue #448)

Teams host one Studio and point it at several Krusta servers, so the Studio also runs
without an app. `krusta-studio` gets a settings type next to `router()`, which keeps its
behaviour (`/studio`, the API of its own origin):

```rust
pub const DEFAULT_BASE_PATH: &str = "/studio";
pub const DEFAULT_API_PREFIX: &str = "/v1";
pub const NOT_BUILT_HINT: &str = "...";       // one terminal line: the UI is missing, how to get it
pub fn ui_built() -> bool;                    // index.html is embedded (reads disk in debug builds)

pub struct Studio { /* private */ }          // Debug, Clone, PartialEq, Eq, Default
impl Studio {
    pub fn builder() -> StudioBuilder;
    pub fn router<S: Clone + Send + Sync + 'static>(&self) -> axum::Router<S>;
    pub fn base_path(&self) -> &str;           // "/" or "/a/b"
    pub fn api_urls(&self) -> &[String];       // default first
}

#[must_use]
pub struct StudioBuilder { /* private */ }   // Debug, Clone, Default
impl StudioBuilder {
    pub fn base_path(self, path: impl Into<String>) -> Self;   // "/studio", "/tools/studio", "/"
    pub fn api_prefix(self, prefix: impl Into<String>) -> Self; // default "/v1"
    pub fn server_url(self, url: impl Into<String>) -> Self;   // repeatable; first is the default
    pub fn asset_url(self, url: impl Into<String>) -> Self;    // CDN copy of the built folder
    pub fn build(self) -> krusta_core::Result<Studio>;          // invalid_input on a bad value
}
```

- Paths start with `/`, lose one trailing slash and hold segments of ASCII letters, digits,
  `-`, `.`, `_` and `~`. URLs are `http` or `https`, without user name, query or fragment,
  with the same rule for their path. Nothing is corrected silently.
- Vite builds the UI with relative links (`./assets/...`). The server rewrites them in
  `index.html` to the base path, or to the asset URL, and adds two `<meta>` tags that the
  UI reads at start: `krusta-studio-base-path` and `krusta-studio-api-urls` (server URL
  plus API prefix, space-separated; `/v1` when no server is given). Tags, not an inline
  script, because the policy forbids inline scripts.
- The `Content-Security-Policy` adds each server origin to `connect-src` and the asset
  origin to `default-src`, `script-src`, `style-src` and `img-src`. The UI can only call the
  servers the Studio was started with.
- The UI keeps the chosen server and one access token per server in local storage. A
  `?token=` link stores its token for the server named by `?server=` (dropped when the
  Studio does not offer it), or the default without `?server=`, never for the server
  picked earlier. When
  the server in use does not answer, a connect form replaces the page: it names the URL,
  says that a remote server must allow the Studio's origin in its CORS settings
  (`CorsConfig::allow_origin` in `krusta-server`), and lets the user pick another server.

`krusta studio [--server <url>]... [--addr <host:port>] [--base-path <path>] [--api-prefix <path>] [--asset-url <url>] [--open]`
serves this router on its own (default address `127.0.0.1:4200`, base path `/`) until
Ctrl-C or `SIGTERM`, and prints its URL and the API URLs. After a stop signal, open
connections get 5 seconds (a second signal stops at once). `--open` opens the browser. A bad flag value
is a usage error (exit code 2). It is the one command that needs an async runtime, so the
CLI depends on `krusta-studio`, `tokio` and `axum` (all already in the workspace) for it.

The built UI is gitignored, so `cargo install --git` and Git dependencies on krusta compile
without it, and every Studio page answers `503` (issue #744). The terminal says so instead
of the browser: `krusta studio` prints `NOT_BUILT_HINT` after its URL when `ui_built()` is
false, and `krusta dev` prints a similar line once when the app's `GET /studio/` answers `503`. Release
builds (the Docker image, `cargo publish`) set `KRUSTA_STUDIO_REQUIRE_UI=1`, which makes the
`krusta-studio` build script fail when `assets/index.html` is missing, so published crates
include the built UI.

### Dev-loop budget

Measured on the `basic` template (server, Studio and model providers) on a 4-core Linux
machine; the `templates` CI job prints the same timings on every run:

| Step | Time |
|---|---|
| Cold `krusta dev` (all dependencies compiled, then `/v1/health` answers) | ~53 s |
| Instructions or `krusta.json` changed, until the restarted app answers | ~0.5 s |
| One-line change in `src/main.rs`, incremental rebuild and restart | ~1.4 s |

The target for the instructions restart was under one second. Most of the 0.5 s is the
300 ms poll interval and the 100 ms debounce; the restart itself takes about 100 ms.

## Alternatives considered

- **`krusta.toml`**: nicer to write by hand, but needs a `toml` dependency (rule 5) and
  JSON gives us a JSON Schema for editor completion for free. Can be added later as a
  second accepted format if users ask.
- **`clap` and `notify`**: better help output and native file events. Not needed for
  four commands and a dev loop that polls a handful of files; can be added with approval.
- **In-process reload** (an HTTP endpoint that re-reads `krusta.json` without restarting):
  keeps in-memory threads across reloads. Deferred: a restart is simple, works for any app,
  and the in-memory store is a dev convenience. Revisit with the server RFC.
- **Generating the manifest by running the binary** (`app --krusta-manifest`): would list
  agents defined only in code. Deferred: needs every app to implement the flag; the
  project file is enough for phase 1.

## Open questions

- Should `krusta dev` keep threads across restarts by defaulting to a SQLite store in
  `target/krusta/dev.db` once `krusta-sqlite` lands?
- Workspaces with several app binaries (`--bin`), and `krusta migrate` (issue 166).
- Docker image output for `krusta build` (issue 89).
- `ProjectPath` does not reject the rarer Windows device names (`CONIN$`, `CONOUT$`,
  `CLOCK$`, superscript `COM¹`), nor paths that differ only by case or Unicode
  normalization, which can collide on Windows and macOS. Add if a bundle ever hits them.
