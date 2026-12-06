//! Repository automation, run with `cargo xtask <command>`.
//!
//! - `cargo xtask quality [--json] [--strict]`: every quality gate, one report.
//! - `cargo xtask metrics [--json]`: coverage, complexity and hotspots (guidance only).
//! - `cargo xtask schema [--check]`: regenerate (or verify) `spec/schemas/`.
//! - `cargo xtask error-sources [--check]`: no error source is a formatted string.
//! - `cargo xtask msrv [--install | --toolchains]`: build every package with the Rust
//!   version it declares.
//! - `cargo xtask studio`: build the Studio UI (`ui/`) into `crates/krusta-studio/assets/`.
//!
//! The "xtask" pattern keeps automation in Rust, in the repository, with no Makefile or
//! shell scripts to keep portable. See <https://github.com/matklad/cargo-xtask>.

// A CLI tool: printing is its job.
#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a command-line tool: printing is its job"
)]

mod error_sources;
mod metrics;
mod msrv;
mod quality;
mod schema;
mod studio;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "\
usage: cargo xtask <command>

commands:
  quality [--json] [--strict]   run every quality gate (--strict: missing tools fail)
  metrics [--json]              coverage, complexity and hotspots; never fails (guidance)
  schema [--check]              regenerate spec/schemas (--check: fail if out of date)
  error-sources [--check]       fail if an error source is a formatted string (--check: quiet on success)
  msrv [--install|--toolchains] build every package with its rust-version (--install: rustup
                                installs missing toolchains first; --toolchains: only list them)
  studio                        build the Studio UI into crates/krusta-studio/assets (needs pnpm)
";

/// A parsed command line.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Quality { json: bool, strict: bool },
    Metrics { json: bool },
    Schema { check: bool },
    ErrorSources { check: bool },
    Msrv(msrv::Mode),
    Studio,
}

fn main() -> ExitCode {
    match parse(std::env::args().skip(1)) {
        Ok(Command::Quality { json, strict }) => quality::run(json, strict),
        Ok(Command::Metrics { json }) => metrics::run(json),
        Ok(Command::Schema { check }) => schema::run(check),
        Ok(Command::ErrorSources { check }) => error_sources::run(check),
        Ok(Command::Msrv(mode)) => msrv::run(mode),
        Ok(Command::Studio) => studio::run(),
        Err(message) => {
            eprint!("{message}\n\n{USAGE}");
            ExitCode::FAILURE
        }
    }
}

/// Parses the arguments after `cargo xtask`. Unknown commands and flags are errors, so a
/// typo such as `--chek` never silently runs something else.
fn parse(args: impl IntoIterator<Item = String>) -> Result<Command, String> {
    let mut args = args.into_iter();
    let command = args.next().ok_or("no command given")?;
    let flags: Vec<String> = args.collect();
    let flag = |name: &str| flags.iter().any(|f| f == name);
    let only = |allowed: &[&str]| match flags.iter().find(|f| !allowed.contains(&f.as_str())) {
        Some(unknown) => Err(format!("unknown flag {unknown:?} for `{command}`")),
        None => Ok(()),
    };
    match command.as_str() {
        "quality" => only(&["--json", "--strict"]).map(|()| Command::Quality {
            json: flag("--json"),
            strict: flag("--strict"),
        }),
        "metrics" => only(&["--json"]).map(|()| Command::Metrics {
            json: flag("--json"),
        }),
        "schema" => only(&["--check"]).map(|()| Command::Schema {
            check: flag("--check"),
        }),
        "error-sources" => only(&["--check"]).map(|()| Command::ErrorSources {
            check: flag("--check"),
        }),
        "msrv" => only(&["--install", "--toolchains"]).and_then(|()| {
            match (flag("--install"), flag("--toolchains")) {
                (false, false) => Ok(Command::Msrv(msrv::Mode::Check)),
                (true, false) => Ok(Command::Msrv(msrv::Mode::InstallAndCheck)),
                (false, true) => Ok(Command::Msrv(msrv::Mode::Toolchains)),
                (true, true) => Err("`msrv` takes --install or --toolchains, not both".to_owned()),
            }
        }),
        "studio" => only(&[]).map(|()| Command::Studio),
        _ => Err(format!("unknown command {command:?}")),
    }
}

/// Root of the workspace (the parent of `xtask/`).
fn workspace_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .map_or(manifest_dir.clone(), PathBuf::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_strs(args: &[&str]) -> Result<Command, String> {
        parse(args.iter().map(|arg| (*arg).to_owned()))
    }

    #[test]
    fn parses_known_commands_and_flags() {
        assert_eq!(
            parse_strs(&["quality", "--strict", "--json"]),
            Ok(Command::Quality {
                json: true,
                strict: true
            })
        );
        assert_eq!(
            parse_strs(&["schema"]),
            Ok(Command::Schema { check: false })
        );
        assert_eq!(
            parse_strs(&["schema", "--check"]),
            Ok(Command::Schema { check: true })
        );
        assert_eq!(
            parse_strs(&["error-sources", "--check"]),
            Ok(Command::ErrorSources { check: true })
        );
        assert_eq!(parse_strs(&["studio"]), Ok(Command::Studio));
        assert_eq!(parse_strs(&["msrv"]), Ok(Command::Msrv(msrv::Mode::Check)));
        assert_eq!(
            parse_strs(&["msrv", "--install"]),
            Ok(Command::Msrv(msrv::Mode::InstallAndCheck))
        );
        assert_eq!(
            parse_strs(&["msrv", "--toolchains"]),
            Ok(Command::Msrv(msrv::Mode::Toolchains))
        );
        assert_eq!(
            parse_strs(&["metrics", "--json"]),
            Ok(Command::Metrics { json: true })
        );
    }

    #[test]
    fn rejects_unknown_flags_and_commands() {
        for args in [
            &["schema", "--chek"][..],
            &["quality", "--json", "--fast"],
            &["quality", "--check"],
            &["studio", "--json"],
            &["msrv", "--json"],
            &["msrv", "--install", "--toolchains"],
            &["metrics", "--strict"],
            &["lint"],
            &[],
        ] {
            assert!(parse_strs(args).is_err(), "{args:?}");
        }
    }
}
