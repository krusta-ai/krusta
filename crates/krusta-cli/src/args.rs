//! Command-line arguments.
//!
//! Parsed by hand: four commands and a few flags do not justify a parser dependency
//! (RFC 0005). Every flag takes its value as the next argument or after `=`.

use std::net::SocketAddr;
use std::path::PathBuf;

use krusta_core::app::{AppName, DEFAULT_ADDR};
use krusta_core::{Error, Result};
use krusta_studio::Studio;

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

Run dev and build inside a Krusta project (a directory with krusta.json and
Cargo.toml).
";

/// A parsed command line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    /// `krusta new`.
    New(NewArgs),
    /// `krusta dev`.
    Dev(DevArgs),
    /// `krusta build`.
    Build(BuildArgs),
    /// `krusta studio`.
    Studio(StudioArgs),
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
        "new" | "dev" | "build" | "studio" | "help" | "version"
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

/// Flags of one command, consumed as they are read so leftovers can be reported.
struct Flags(Vec<(String, Option<String>)>);

impl Flags {
    /// Known flags that take a value.
    const WITH_VALUE: [&'static str; 9] = [
        "--addr",
        "--out",
        "--target",
        "--template",
        "--krusta-path",
        "--server",
        "--base-path",
        "--api-prefix",
        "--asset-url",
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
}
