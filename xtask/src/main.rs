//! Repository automation, run with `cargo xtask <command>`.
//!
//! - `cargo xtask quality [--json] [--strict]`: every quality gate, one report.
//! - `cargo xtask schema [--check]`: regenerate (or verify) `spec/schemas/`.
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

mod quality;
mod schema;
mod studio;

use std::path::PathBuf;
use std::process::ExitCode;

const USAGE: &str = "\
usage: cargo xtask <command>

commands:
  quality [--json] [--strict]   run every quality gate (--strict: missing tools fail)
  schema [--check]              regenerate spec/schemas (--check: fail if out of date)
  studio                        build the Studio UI into crates/krusta-studio/assets (needs pnpm)
";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flag = |name: &str| args.iter().any(|a| a == name);
    match args.first().map(String::as_str) {
        Some("quality") => quality::run(flag("--json"), flag("--strict")),
        Some("schema") => schema::run(flag("--check")),
        Some("studio") => studio::run(),
        _ => {
            eprint!("{USAGE}");
            ExitCode::FAILURE
        }
    }
}

/// Root of the workspace (the parent of `xtask/`).
fn workspace_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .map_or(manifest_dir.clone(), PathBuf::from)
}
