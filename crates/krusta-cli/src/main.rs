//! The `krusta` command: `krusta new`, `krusta dev`, `krusta build` and `krusta studio`
//! (RFC 0005), and `krusta traces` and `krusta observe mcp` (RFC 0013).
//!
//! The CLI never links against the app. It builds it with Cargo and talks to it through
//! environment variables (`KRUSTA_MODE`, `KRUSTA_ADDR`, `KRUSTA_PROJECT_DIR`) and
//! `GET /v1/health`, so it works with any binary that follows that contract.

// A command-line tool talks to its user on the terminal; the workspace denies printing only
// so that libraries never do it.
#![expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "a command-line tool talks to its user on the terminal"
)]

mod args;
mod bundle;
mod cargo;
mod dev;
mod new;
mod observe;
mod project;
mod studio;
mod traces;
mod watch;

use std::process::ExitCode;

use krusta_core::{Error, ErrorCode, Result};

use crate::args::Command;
use crate::project::Project;

fn main() -> ExitCode {
    let args = std::env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string().map_err(|arg| {
                Error::invalid_input(format!("argument {} is not valid UTF-8", arg.display()))
            })
        })
        .collect::<Result<Vec<_>>>();
    match args.and_then(run) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            say(&format!("error: {err}"));
            if err.code() == ErrorCode::InvalidInput {
                ExitCode::from(2)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

fn run(args: impl IntoIterator<Item = String>) -> Result<()> {
    match args::parse(args)? {
        Command::Help => {
            print!("{}", args::USAGE);
            Ok(())
        }
        Command::Missing => {
            eprint!("{}", args::USAGE);
            Err(Error::invalid_input("no command given; run `krusta help`"))
        }
        Command::Version => {
            println!("krusta {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Command::New(new_args) => {
            let cwd =
                std::env::current_dir().map_err(io_error("cannot read the current directory"))?;
            let dir = new::run(&new_args, &cwd)?;
            say(&format!(
                "created {} from the {} template. Next:\n\n  cd {}\n  export ANTHROPIC_API_KEY=...   # or change the model in krusta.json\n  krusta dev\n",
                dir.display(),
                new_args.template.name(),
                new_args.name,
            ));
            Ok(())
        }
        // `dev::run` only returns on error: its `Ok` type is uninhabited.
        Command::Dev(dev_args) => match dev::run(current_project()?, &dev_args)? {},
        Command::Build(build_args) => {
            let out = bundle::run(&current_project()?, &build_args)?;
            println!("{}", out.display());
            Ok(())
        }
        Command::Studio(studio_args) => studio::run(&studio_args),
        Command::Traces(traces_args) => traces::run(&traces_args),
        Command::ObserveMcp(observe_args) => observe::run(&observe_args),
    }
}

fn current_project() -> Result<Project> {
    let cwd = std::env::current_dir().map_err(io_error("cannot read the current directory"))?;
    Project::discover(&cwd)
}

/// Prints a status line for the person at the terminal (stderr, so stdout stays usable by
/// scripts).
pub(crate) fn say(line: &str) {
    eprintln!("krusta: {line}");
}

/// Maps an I/O error to a backend error that says what was being done.
pub(crate) fn io_error(context: &str) -> impl FnOnce(std::io::Error) -> Error + '_ {
    move |err| Error::new(ErrorCode::Backend, format!("{context}: {err}")).with_source(err)
}
