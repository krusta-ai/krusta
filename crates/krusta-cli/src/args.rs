//! Command-line arguments.
//!
//! Parsed by hand: a few commands and flags do not justify a parser dependency
//! (RFC 0005). Every flag takes its value as the next argument or after `=`.

use std::net::SocketAddr;
use std::path::PathBuf;

use krusta_core::app::{AppName, DEFAULT_ADDR};
use krusta_core::id::{AgentId, RunId, ThreadId};
use krusta_core::observe::{
    AggregateQuery, DEFAULT_QUERY_LIMIT, SpanFilter, StatusFilter, TimeRange, TraceFilter,
    TraceQueryRequest,
};
use krusta_core::page::{MAX_PAGE_SIZE, PageRequest};
use krusta_core::trace::{TraceId, UnixNanos};
use krusta_core::{Error, Result};
use krusta_studio::Studio;
use serde::de::DeserializeOwned;

/// Address `krusta studio` serves on by default: next to the app's `127.0.0.1:4111`.
pub(crate) const DEFAULT_STUDIO_ADDR: &str = "127.0.0.1:4200";

/// Help text for `krusta help`.
pub(crate) const USAGE: &str = "\
krusta: create, run and build Krusta apps

Usage:
  krusta new <name> [--template basic|mcp|daytona] [--krusta-git | --krusta-path <dir>]
  krusta dev [--addr <host:port>] [--open] [--release]
  krusta build [--out <dir>] [--target <triple>]
  krusta studio [--server <url>]... [--addr <host:port>] [--base-path <path>]
                [--api-prefix <path>] [--asset-url <url>] [--open]
  krusta traces list [--agent <id>] [--status ok|error|unset] [--run <id>]
                     [--thread <id>] [--start <ns>] [--end <ns>]
  krusta traces get <trace_id>
  krusta traces query --filter <json|@file>
  krusta traces aggregate --query <json|@file>
                (each with [--server <url>] [--format table|json];
                 list and query with [--limit <n>] [--cursor <c>])
  krusta observe mcp [--server <url>]
  krusta help | --help | -h      (also: krusta <command> --help)
  krusta version | --version

Commands:
  new      Create a project in ./<name> from a template (default: basic).
           The project depends on the krusta release of this CLI (=<version>).
           --krusta-git depends on the git main branch instead, --krusta-path on a
           local Krusta checkout.
  dev      Build and run the app; restart on change. Changes to krusta.json and
           instructions files restart the binary without recompiling.
  build    Build a release bundle: binary, krusta.json, instructions files and
           krusta-manifest.json (default: target/krusta/bundle).
  studio   Serve Studio on its own (default http://127.0.0.1:4200/) for the
           Krusta servers given with --server (repeatable; the first is the
           default, the others are offered in Settings). Each server must allow
           this Studio's origin in its CORS settings. Without --server, Studio
           calls /v1 on its own origin (behind a proxy that routes the API to a
           server). --base-path serves it under a path behind a
           proxy, --api-prefix changes the API path (default /v1), --asset-url
           loads the built files from a CDN copy.

  traces   Read the traces of a running server (default http://127.0.0.1:4111, or
           KRUSTA_URL), sending KRUSTA_API_KEY as the bearer token when set.
           list filters on the root span of each trace (times in nanoseconds since
           the epoch); query takes a TraceFilter, aggregate an AggregateQuery, as
           JSON or @file (RFC 0013). query and aggregate need the tenant's owner
           when the server checks tokens. --format defaults to table on a terminal
           and json otherwise.

  observe  `observe mcp` serves the Observe MCP tools over stdio for coding agents:
           search_traces, get_trace, list_errors and aggregate, read from the
           server (same --server, KRUSTA_URL and KRUSTA_API_KEY as traces).

Run dev and build inside a Krusta project (a directory with krusta.json and
Cargo.toml).
";

/// A parsed command line.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Command {
    /// `krusta new`.
    New(NewArgs),
    /// `krusta dev`.
    Dev(DevArgs),
    /// `krusta build`.
    Build(BuildArgs),
    /// `krusta studio`.
    Studio(StudioArgs),
    /// `krusta traces` (boxed: its filters are much larger than the other commands).
    Traces(Box<TracesArgs>),
    /// `krusta observe mcp`.
    ObserveMcp(ObserveMcpArgs),
    /// `krusta help`, or `-h`/`--help` after any command.
    Help,
    /// No command at all: a usage error.
    Missing,
    /// `krusta version`.
    Version,
}

/// Options of `krusta new`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NewArgs {
    /// Name of the app and of its directory.
    pub(crate) name: AppName,
    /// Which project to generate.
    pub(crate) template: Template,
    /// Where the generated project gets the `krusta` crate from.
    pub(crate) krusta: KrustaSource,
}

/// Project templates of `krusta new`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Template {
    /// One agent served over HTTP, with Studio in dev.
    Basic,
    /// The basic app plus the tools of an MCP server.
    Mcp,
    /// The basic app plus code execution and file tools in a Daytona sandbox.
    Daytona,
}

impl Template {
    /// Every template, for help and tests.
    pub(crate) const ALL: [Self; 3] = [Self::Basic, Self::Mcp, Self::Daytona];

    /// Name used on the command line.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Basic => "basic",
            Self::Mcp => "mcp",
            Self::Daytona => "daytona",
        }
    }
}

/// Where the generated `Cargo.toml` takes `krusta` from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KrustaSource {
    /// The published release this CLI belongs to, pinned with `=` (the default).
    Release,
    /// The `main` branch of the Git repository (`--krusta-git`).
    Git,
    /// A local checkout: the repository root or `crates/krusta`.
    Path(PathBuf),
}

/// Options of `krusta dev`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DevArgs {
    /// Address the app serves on.
    pub(crate) addr: SocketAddr,
    /// Open Studio in the browser once the app is ready.
    pub(crate) open: Open,
    /// Cargo profile used for the dev build.
    pub(crate) profile: Profile,
}

/// Whether `krusta dev` opens the browser.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Open {
    /// Open Studio once the app answers.
    Browser,
    /// Only print the URL.
    No,
}

/// Cargo profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Profile {
    /// `cargo build`.
    Dev,
    /// `cargo build --release`.
    Release,
}

/// Options of `krusta build`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct BuildArgs {
    /// Bundle directory; default `<target dir>/krusta/bundle`.
    pub(crate) out: Option<PathBuf>,
    /// Target triple passed to `cargo build --target`.
    pub(crate) target: Option<String>,
}

/// Options of `krusta observe mcp`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObserveMcpArgs {
    /// `--server`, as for `krusta traces`.
    pub(crate) server: Option<String>,
}

/// Options of `krusta traces`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TracesArgs {
    /// `--server`: base URL of the server, without `/v1`. `None` reads `KRUSTA_URL`, then
    /// falls back to [`DEFAULT_SERVER`].
    pub(crate) server: Option<String>,
    /// How to print the answer; `None` picks by whether stdout is a terminal.
    pub(crate) format: Option<Format>,
    /// What to read.
    pub(crate) action: TracesAction,
}

/// How `krusta traces` prints its answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Format {
    /// Aligned columns for a person.
    Table,
    /// The server's JSON, pretty-printed, for scripts.
    Json,
}

/// The subcommands of `krusta traces`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TracesAction {
    /// `GET /v1/traces`: conditions on the root span.
    List {
        /// Conditions on the root span.
        root: Box<SpanFilter>,
        /// Which page.
        page: PageRequest,
    },
    /// `GET /v1/traces/{trace_id}`.
    Get(TraceId),
    /// `POST /v1/traces/query`.
    Query(Box<TraceQueryRequest>),
    /// `POST /v1/traces/aggregate`.
    Aggregate(Box<AggregateQuery>),
}

/// Options of `krusta studio`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StudioArgs {
    /// Address to serve on.
    pub(crate) addr: SocketAddr,
    /// Base path, servers, API prefix and asset URL, already validated.
    pub(crate) studio: Studio,
    /// Open Studio in the browser once it listens.
    pub(crate) open: Open,
}

/// Parses the arguments after the program name.
pub(crate) fn parse(args: impl IntoIterator<Item = String>) -> Result<Command> {
    let mut args = args.into_iter();
    let Some(command) = args.next() else {
        return Ok(Command::Missing);
    };
    let args: Vec<String> = args.collect();
    let known = matches!(
        command.as_str(),
        "new" | "dev" | "build" | "studio" | "traces" | "observe" | "help" | "version"
    );
    if known && args.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(Command::Help);
    }
    let mut args = args.into_iter();
    if command == "new" {
        let name = args
            .next()
            .filter(|name| !name.starts_with('-'))
            .ok_or_else(|| Error::invalid_input("`krusta new` needs a name: krusta new <name>"))?;
        return parse_new(&name, Flags::split(args)?);
    }
    if command == "traces" {
        return parse_traces(args);
    }
    if command == "observe" {
        return parse_observe(args);
    }
    let flags = Flags::split(args)?;
    match command.as_str() {
        "dev" => parse_dev(flags),
        "build" => parse_build(flags),
        "studio" => parse_studio(flags),
        "help" | "--help" | "-h" => flags.none_left().map(|()| Command::Help),
        "version" | "--version" | "-V" => flags.none_left().map(|()| Command::Version),
        "factory" => Err(Error::unsupported(
            "`krusta factory` is reserved and not available yet",
        )),
        other => Err(Error::invalid_input(format!(
            "unknown command {other:?}; run `krusta help`"
        ))),
    }
}

fn parse_new(name: &str, mut flags: Flags) -> Result<Command> {
    let name = AppName::try_from(name)?;
    let template = match flags.value("--template").as_deref() {
        None => Template::Basic,
        Some(value) => Template::ALL
            .into_iter()
            .find(|template| template.name() == value)
            .ok_or_else(|| {
                Error::invalid_input(format!(
                    "unknown template {value:?}; use basic, mcp or daytona"
                ))
            })?,
    };
    let krusta = match (flags.switch("--krusta-git"), flags.value("--krusta-path")) {
        (false, None) => KrustaSource::Release,
        (true, None) => KrustaSource::Git,
        (false, Some(path)) => KrustaSource::Path(PathBuf::from(path)),
        (true, Some(_)) => {
            return Err(Error::invalid_input(
                "--krusta-git and --krusta-path are exclusive; choose one",
            ));
        }
    };
    flags.none_left()?;
    Ok(Command::New(NewArgs {
        name,
        template,
        krusta,
    }))
}

/// `--addr`, or `default`, as a socket address.
fn parse_addr(flags: &mut Flags, default: &str) -> Result<SocketAddr> {
    let addr = flags.value("--addr").unwrap_or_else(|| default.to_owned());
    addr.parse().map_err(|err: std::net::AddrParseError| {
        Error::invalid_input(format!("--addr {addr:?} is not a host:port address")).with_source(err)
    })
}

/// `--open` as an [`Open`].
fn parse_open(flags: &mut Flags) -> Open {
    if flags.switch("--open") {
        Open::Browser
    } else {
        Open::No
    }
}

fn parse_dev(mut flags: Flags) -> Result<Command> {
    let addr = parse_addr(&mut flags, DEFAULT_ADDR)?;
    let open = parse_open(&mut flags);
    let profile = if flags.switch("--release") {
        Profile::Release
    } else {
        Profile::Dev
    };
    flags.none_left()?;
    Ok(Command::Dev(DevArgs {
        addr,
        open,
        profile,
    }))
}

fn parse_build(mut flags: Flags) -> Result<Command> {
    let out = flags.value("--out").map(PathBuf::from);
    let target = flags.value("--target");
    if let Some(target) = &target {
        let valid = target.starts_with(|c: char| c.is_ascii_alphanumeric())
            && target
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'));
        if !valid {
            return Err(Error::invalid_input(format!(
                "--target {target:?} is not a target triple"
            )));
        }
    }
    flags.none_left()?;
    Ok(Command::Build(BuildArgs { out, target }))
}

fn parse_studio(mut flags: Flags) -> Result<Command> {
    let addr = parse_addr(&mut flags, DEFAULT_STUDIO_ADDR)?;
    let open = parse_open(&mut flags);
    // Standalone, the Studio owns its host: serve it at the root unless told otherwise.
    let mut builder =
        Studio::builder().base_path(flags.value("--base-path").unwrap_or_else(|| "/".to_owned()));
    if let Some(prefix) = flags.value("--api-prefix") {
        builder = builder.api_prefix(prefix);
    }
    if let Some(url) = flags.value("--asset-url") {
        builder = builder.asset_url(url);
    }
    // `--server` repeats; `value` takes the first one left, so the order is kept.
    while let Some(url) = flags.value("--server") {
        builder = builder.server_url(url);
    }
    flags.none_left()?;
    Ok(Command::Studio(StudioArgs {
        addr,
        studio: builder.build()?,
        open,
    }))
}

/// Server `krusta traces` reads by default: the app's address under `krusta dev`.
pub(crate) const DEFAULT_SERVER: &str = "http://127.0.0.1:4111";

fn parse_traces(mut args: impl Iterator<Item = String>) -> Result<Command> {
    let sub = args.next().ok_or_else(|| {
        Error::invalid_input("`krusta traces` needs list, get, query or aggregate")
    })?;
    let trace_id = if sub == "get" {
        let id = args
            .next()
            .filter(|id| !id.starts_with('-'))
            .ok_or_else(|| Error::invalid_input("`krusta traces get` needs a trace id"))?;
        Some(TraceId::try_from(id)?)
    } else {
        None
    };
    let mut flags = Flags::split(args)?;
    let server = flags.value("--server");
    let format = match flags.value("--format").as_deref() {
        None => None,
        Some("table") => Some(Format::Table),
        Some("json") => Some(Format::Json),
        Some(other) => {
            return Err(Error::invalid_input(format!(
                "unknown format {other:?}; use table or json"
            )));
        }
    };
    let action = match (sub.as_str(), trace_id) {
        ("list", _) => TracesAction::List {
            root: Box::new(parse_root(&mut flags)?),
            page: parse_page(&mut flags)?,
        },
        ("get", Some(id)) => TracesAction::Get(id),
        ("query", _) => {
            let filter = flags
                .value("--filter")
                .ok_or_else(|| Error::invalid_input("`krusta traces query` needs --filter"))?;
            let filter: TraceFilter = json_arg("--filter", &filter)?;
            let page = parse_page(&mut flags)?;
            TracesAction::Query(Box::new(TraceQueryRequest {
                filter,
                limit: page.limit,
                cursor: page.cursor,
            }))
        }
        ("aggregate", _) => {
            let query = flags
                .value("--query")
                .ok_or_else(|| Error::invalid_input("`krusta traces aggregate` needs --query"))?;
            TracesAction::Aggregate(Box::new(json_arg("--query", &query)?))
        }
        (other, _) => {
            return Err(Error::invalid_input(format!(
                "unknown `krusta traces` command {other:?}; use list, get, query or aggregate"
            )));
        }
    };
    flags.none_left()?;
    Ok(Command::Traces(Box::new(TracesArgs {
        server,
        format,
        action,
    })))
}

fn parse_observe(mut args: impl Iterator<Item = String>) -> Result<Command> {
    match args.next().as_deref() {
        Some("mcp") => {
            let mut flags = Flags::split(args)?;
            let server = flags.value("--server");
            flags.none_left()?;
            Ok(Command::ObserveMcp(ObserveMcpArgs { server }))
        }
        Some(other) => Err(Error::invalid_input(format!(
            "unknown `krusta observe` command {other:?}; use mcp"
        ))),
        None => Err(Error::invalid_input(
            "`krusta observe` needs a command: mcp",
        )),
    }
}

/// The root conditions of `krusta traces list`.
fn parse_root(flags: &mut Flags) -> Result<SpanFilter> {
    let status = match flags.value("--status").as_deref() {
        None => None,
        Some("ok") => Some(StatusFilter::Ok),
        Some("error") => Some(StatusFilter::Error),
        Some("unset") => Some(StatusFilter::Unset),
        Some(other) => {
            return Err(Error::invalid_input(format!(
                "unknown status {other:?}; use ok, error or unset"
            )));
        }
    };
    let time =
        |flag: &str, flags: &mut Flags| flags.value(flag).map(UnixNanos::try_from).transpose();
    let (start, end) = (time("--start", flags)?, time("--end", flags)?);
    Ok(SpanFilter {
        time: TimeRange::new(start, end)?,
        status,
        agent_id: flags.value("--agent").map(AgentId::try_from).transpose()?,
        run_id: flags.value("--run").map(RunId::try_from).transpose()?,
        thread_id: flags
            .value("--thread")
            .map(ThreadId::try_from)
            .transpose()?,
        ..SpanFilter::default()
    })
}

/// `--limit` (default 50, 1 to 1000) and `--cursor`.
fn parse_page(flags: &mut Flags) -> Result<PageRequest> {
    let limit = match flags.value("--limit") {
        None => DEFAULT_QUERY_LIMIT,
        Some(raw) => raw
            .parse::<u32>()
            .ok()
            .filter(|limit| (1..=MAX_PAGE_SIZE).contains(limit))
            .ok_or_else(|| {
                Error::invalid_input(format!(
                    "--limit must be a number from 1 to {MAX_PAGE_SIZE}, not {raw:?}"
                ))
            })?,
    };
    Ok(PageRequest {
        limit,
        cursor: flags.value("--cursor"),
    })
}

/// A JSON value given inline or, after `@`, as a file to read.
fn json_arg<T: DeserializeOwned>(flag: &str, raw: &str) -> Result<T> {
    let text = match raw.strip_prefix('@') {
        Some(path) => std::fs::read_to_string(path).map_err(|err| {
            Error::invalid_input(format!("{flag}: cannot read {path}: {err}")).with_source(err)
        })?,
        None => raw.to_owned(),
    };
    serde_json::from_str(&text)
        .map_err(|err| Error::invalid_input(format!("{flag} is not valid: {err}")).with_source(err))
}

/// Flags of one command, consumed as they are read so leftovers can be reported.
struct Flags(Vec<(String, Option<String>)>);

impl Flags {
    /// Known flags that take a value.
    const WITH_VALUE: [&'static str; 20] = [
        "--addr",
        "--out",
        "--target",
        "--template",
        "--krusta-path",
        "--server",
        "--base-path",
        "--api-prefix",
        "--asset-url",
        "--format",
        "--agent",
        "--status",
        "--run",
        "--thread",
        "--start",
        "--end",
        "--limit",
        "--cursor",
        "--filter",
        "--query",
    ];

    fn split(args: impl Iterator<Item = String>) -> Result<Self> {
        let mut flags = Vec::new();
        let mut args = args.peekable();
        while let Some(arg) = args.next() {
            if !arg.starts_with("--") {
                return Err(Error::invalid_input(format!(
                    "unexpected argument {arg:?}; run `krusta help`"
                )));
            }
            match arg.split_once('=') {
                Some((name, value)) => flags.push((name.to_owned(), Some(value.to_owned()))),
                None if Self::WITH_VALUE.contains(&arg.as_str()) => {
                    let value = args
                        .next()
                        .ok_or_else(|| Error::invalid_input(format!("{arg} needs a value")))?;
                    flags.push((arg, Some(value)));
                }
                None => flags.push((arg, None)),
            }
        }
        Ok(Self(flags))
    }

    fn value(&mut self, name: &str) -> Option<String> {
        let index = self.0.iter().position(|(flag, _)| flag == name)?;
        self.0.remove(index).1
    }

    fn switch(&mut self, name: &str) -> bool {
        match self
            .0
            .iter()
            .position(|(flag, value)| flag == name && value.is_none())
        {
            Some(index) => {
                self.0.remove(index);
                true
            }
            None => false,
        }
    }

    fn none_left(self) -> Result<()> {
        match self.0.first() {
            None => Ok(()),
            Some((flag, _)) => Err(Error::invalid_input(format!(
                "unexpected or repeated flag {flag}; run `krusta help`"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_str(line: &str) -> Result<Command> {
        parse(line.split_whitespace().map(str::to_owned))
    }

    #[test]
    fn defaults() {
        assert_eq!(parse_str("").unwrap(), Command::Missing);
        let Command::Dev(dev) = parse_str("dev").unwrap() else {
            panic!("not dev")
        };
        assert_eq!(dev.addr, DEFAULT_ADDR.parse().unwrap());
        assert_eq!(dev.open, Open::No);
        assert_eq!(dev.profile, Profile::Dev);
        assert_eq!(
            parse_str("build").unwrap(),
            Command::Build(BuildArgs::default())
        );
    }

    #[test]
    fn invalid_addr_keeps_the_parse_error_as_source() {
        let err = parse_str("dev --addr nowhere").unwrap_err();
        assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
        assert!(std::error::Error::source(&err).is_some());
    }

    #[test]
    fn flags_with_values() {
        let Command::Dev(dev) = parse_str("dev --addr 0.0.0.0:8080 --open --release").unwrap()
        else {
            panic!("not dev")
        };
        assert_eq!(dev.addr, "0.0.0.0:8080".parse().unwrap());
        assert_eq!(dev.open, Open::Browser);
        assert_eq!(dev.profile, Profile::Release);
        assert_eq!(
            parse_str("build --out=dist --target x86_64-unknown-linux-musl").unwrap(),
            Command::Build(BuildArgs {
                out: Some(PathBuf::from("dist")),
                target: Some("x86_64-unknown-linux-musl".to_owned()),
            })
        );
    }

    #[test]
    fn studio_command() {
        let Command::Studio(studio) = parse_str("studio").unwrap() else {
            panic!("not studio")
        };
        assert_eq!(studio.addr, DEFAULT_STUDIO_ADDR.parse().unwrap());
        assert_eq!(studio.open, Open::No);
        assert_eq!(studio.studio.base_path(), "/");
        assert_eq!(studio.studio.api_urls(), ["/v1"]);

        let line = "studio --server https://a.example.com --addr 0.0.0.0:9000 --open \
                    --server=https://b.example.com/krusta --base-path /tools/studio \
                    --api-prefix /api --asset-url https://cdn.example.com/s";
        let Command::Studio(studio) = parse_str(line).unwrap() else {
            panic!("not studio")
        };
        assert_eq!(studio.addr, "0.0.0.0:9000".parse().unwrap());
        assert_eq!(studio.open, Open::Browser);
        assert_eq!(studio.studio.base_path(), "/tools/studio");
        assert_eq!(
            studio.studio.api_urls(),
            [
                "https://a.example.com/api",
                "https://b.example.com/krusta/api"
            ]
        );
        for bad in [
            "studio --server",
            "studio --server ftp://a.example.com",
            "studio --base-path tools",
            "studio --api-prefix /",
            "studio --asset-url cdn.example.com",
            "studio --base-path /a --base-path /b",
            "studio x",
            "studio --release",
        ] {
            let err = parse_str(bad).unwrap_err();
            assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput, "{bad}");
        }
        assert_eq!(parse_str("studio --help").unwrap(), Command::Help);
    }

    #[test]
    fn new_command() {
        let Command::New(new) = parse_str("new demo").unwrap() else {
            panic!("not new")
        };
        assert_eq!(new.name.as_str(), "demo");
        assert_eq!(new.template, Template::Basic);
        assert_eq!(new.krusta, KrustaSource::Release);
        let Command::New(new) = parse_str("new demo --krusta-git").unwrap() else {
            panic!("not new")
        };
        assert_eq!(new.krusta, KrustaSource::Git);
        let Command::New(new) =
            parse_str("new demo --template daytona --krusta-path ../k").unwrap()
        else {
            panic!("not new")
        };
        assert_eq!(new.template, Template::Daytona);
        assert_eq!(new.krusta, KrustaSource::Path(PathBuf::from("../k")));
        for bad in [
            "new",
            "new --template mcp",
            "new Demo",
            "new demo --template x",
            "new demo x",
            "new demo --krusta-git --krusta-path ../k",
            "new demo --krusta-git=yes",
            "new demo --krusta-git --krusta-git",
        ] {
            assert!(parse_str(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn help_after_any_command() {
        for line in [
            "help",
            "--help",
            "-h",
            "dev --help",
            "dev -h",
            "build --help",
            "build --out dist -h",
            "new --help",
            "new demo --help",
            "version --help",
        ] {
            assert_eq!(parse_str(line).unwrap(), Command::Help, "{line}");
        }
        assert!(parse_str("deploy --help").is_err());
    }

    #[test]
    fn rejects_mistakes() {
        for bad in [
            "deploy",
            "dev --addr",
            "dev --addr nope",
            "dev --verbose",
            "dev --open --open",
            "dev extra",
            "build --target a;b",
            "build --target --release",
            "factory",
            "help --x",
        ] {
            assert!(parse_str(bad).is_err(), "{bad}");
        }
    }

    fn traces(line: &str) -> TracesArgs {
        match parse_str(line).unwrap() {
            Command::Traces(args) => *args,
            other => panic!("not traces: {other:?}"),
        }
    }

    #[test]
    fn traces_list_filters_on_the_root() {
        let args = traces(
            "traces list --agent echo --status error --run r-1 --thread t1 --start 10 --end 20 \
             --limit 5 --cursor c --server http://example.test --format json",
        );
        assert_eq!(args.server.as_deref(), Some("http://example.test"));
        assert_eq!(args.format, Some(Format::Json));
        let TracesAction::List { root, page } = args.action else {
            panic!("not list")
        };
        assert_eq!(root.agent_id.unwrap().as_str(), "echo");
        assert_eq!(root.status, Some(StatusFilter::Error));
        assert_eq!(root.run_id.unwrap().as_str(), "r-1");
        assert_eq!(root.thread_id.unwrap().as_str(), "t1");
        assert_eq!(
            root.time,
            TimeRange::new(Some(UnixNanos(10)), Some(UnixNanos(20))).unwrap()
        );
        assert_eq!(
            page,
            PageRequest {
                limit: 5,
                cursor: Some("c".into())
            }
        );

        let args = traces("traces list");
        assert_eq!(args.server, None);
        assert_eq!(args.format, None);
        let TracesAction::List { root, page } = args.action else {
            panic!("not list")
        };
        assert_eq!(*root, SpanFilter::default());
        assert_eq!(page.limit, DEFAULT_QUERY_LIMIT);
    }

    #[test]
    fn traces_get_query_and_aggregate() {
        let id = "a".repeat(32);
        let args = traces(&format!("traces get {id}"));
        assert_eq!(
            args.action,
            TracesAction::Get(TraceId::try_from(id).unwrap())
        );

        let filter = r#"{"has_span":{"kinds":["tool"]}}"#;
        let TracesAction::Query(request) =
            traces(&format!("traces query --filter {filter} --limit 7")).action
        else {
            panic!("not query")
        };
        assert_eq!(request.limit, 7);
        assert!(request.filter.has_span.is_some());

        let dir = std::env::temp_dir().join(format!("krusta-traces-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("query.json");
        std::fs::write(
            &file,
            r#"{"time":{"start_unix_nano":"0","end_unix_nano":"100"},"measures":[{"type":"count"}]}"#,
        )
        .unwrap();
        let TracesAction::Aggregate(query) =
            traces(&format!("traces aggregate --query @{}", file.display())).action
        else {
            panic!("not aggregate")
        };
        assert_eq!(query.measures().len(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn observe_mcp() {
        assert_eq!(
            parse_str("observe mcp --server http://example.test").unwrap(),
            Command::ObserveMcp(ObserveMcpArgs {
                server: Some("http://example.test".into())
            })
        );
        assert_eq!(
            parse_str("observe mcp").unwrap(),
            Command::ObserveMcp(ObserveMcpArgs { server: None })
        );
        for bad in [
            "observe",
            "observe serve",
            "observe mcp --format json",
            "observe mcp x",
        ] {
            assert!(parse_str(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn traces_rejects_mistakes() {
        for bad in [
            "traces",
            "traces show",
            "traces get",
            "traces get nope",
            "traces list --status maybe",
            "traces list --start soon",
            "traces list --start 20 --end 10",
            "traces list --limit 0",
            "traces list --limit 1001",
            "traces list --format yaml",
            "traces list --filter {}",
            "traces query",
            "traces query --filter nope",
            "traces query --filter @/no/such/file.json",
            "traces aggregate --query {}",
        ] {
            assert!(parse_str(bad).is_err(), "{bad}");
        }
        assert_eq!(parse_str("traces list --help").unwrap(), Command::Help);
    }
}
