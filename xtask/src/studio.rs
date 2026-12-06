//! `cargo xtask studio`: build the Krusta Studio UI (`ui/`) into
//! `crates/krusta-studio/assets/`, where `krusta-studio` embeds it.
//!
//! Runs `pnpm install --frozen-lockfile`, then `pnpm --dir ui build`, from the workspace
//! root. Needs Node.js 22.12+ and pnpm (`corepack enable` provides the pinned version).

use std::process::{Command, ExitCode};

/// The commands to run, in order.
const STEPS: &[&[&str]] = &[&["install", "--frozen-lockfile"], &["--dir", "ui", "build"]];

pub(crate) fn run() -> ExitCode {
    let root = crate::workspace_root();
    for args in STEPS {
        let command = format!("pnpm {}", args.join(" "));
        eprintln!("==> {command}");
        match Command::new("pnpm").args(*args).current_dir(&root).status() {
            Ok(status) if status.success() => {}
            Ok(status) => {
                eprintln!("`{command}` failed: {status}");
                return ExitCode::FAILURE;
            }
            Err(err) => {
                eprintln!(
                    "could not start `{command}`: {err}\n\
                     install Node.js 22.12+ and run `corepack enable` to get pnpm"
                );
                return ExitCode::FAILURE;
            }
        }
    }
    eprintln!("studio: built into crates/krusta-studio/assets/");
    ExitCode::SUCCESS
}
