//! Running Cargo and finding the binary it built.

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};

use krusta_core::{Error, ErrorCode, Result};
use serde::Deserialize;

use crate::args::Profile;
use crate::project::{Project, cargo};

/// Builds the app's binary and returns its path.
///
/// Compiler diagnostics go to the terminal as usual; Cargo's JSON messages on stdout tell
/// which file is the executable.
pub(crate) fn build(project: &Project, profile: Profile, target: Option<&str>) -> Result<PathBuf> {
    let mut command = Command::new(cargo());
    command
        .args(["build", "--message-format=json-render-diagnostics", "--bin"])
        .arg(project.bin_name())
        .arg("--manifest-path")
        .arg(project.root.join("Cargo.toml"))
        .current_dir(&project.root)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    if profile == Profile::Release {
        command.arg("--release");
    }
    if let Some(target) = target {
        command.args(["--target", target]);
    }
    let mut child = command
        .spawn()
        .map_err(crate::io_error("cannot run `cargo build`"))?;
    let mut executable = None;
    if let Some(stdout) = child.stdout.take() {
        for line in BufReader::new(stdout).lines() {
            let line = match line {
                Ok(line) => line,
                Err(err) => {
                    // Do not leave Cargo running (or a zombie) behind; the read error is
                    // what the caller needs to see, so these results are ignored.
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(crate::io_error("cannot read cargo output")(err));
                }
            };
            if let Some(path) = executable_in(&line, project.bin_name()) {
                executable = Some(path);
            }
        }
    }
    let status = child
        .wait()
        .map_err(crate::io_error("cannot wait for `cargo build`"))?;
    if !status.success() {
        return Err(Error::new(ErrorCode::Backend, "`cargo build` failed"));
    }
    executable.ok_or_else(|| {
        Error::new(
            ErrorCode::Backend,
            format!(
                "`cargo build` did not report a binary named {:?}",
                project.bin_name()
            ),
        )
    })
}

#[derive(Deserialize)]
struct Message {
    reason: String,
    #[serde(default)]
    target: Option<MessageTarget>,
    #[serde(default)]
    executable: Option<PathBuf>,
}

#[derive(Deserialize)]
struct MessageTarget {
    name: String,
    kind: Vec<String>,
}

/// The executable path in one line of `--message-format=json` output, if the line reports
/// the binary `name`.
fn executable_in(line: &str, name: &str) -> Option<PathBuf> {
    let message: Message = serde_json::from_str(line).ok()?;
    let target = message.target?;
    let is_our_bin = target.name == name && target.kind.iter().any(|kind| kind == "bin");
    if message.reason == "compiler-artifact" && is_our_bin {
        message.executable
    } else {
        None
    }
}

/// The target triple of the host, from `rustc -vV`.
pub(crate) fn host_triple() -> Result<String> {
    let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let output = Command::new(rustc)
        .arg("-vV")
        .output()
        .map_err(crate::io_error("cannot run `rustc -vV`"))?;
    if !output.status.success() {
        return Err(Error::new(ErrorCode::Backend, "`rustc -vV` failed"));
    }
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("host: "))
        .map(str::to_owned)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Backend,
                "`rustc -vV` did not report a host triple",
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_the_executable_of_our_binary_only() {
        let ours = r#"{"reason":"compiler-artifact","target":{"name":"demo","kind":["bin"]},"executable":"/t/debug/demo"}"#;
        let lib = r#"{"reason":"compiler-artifact","target":{"name":"demo","kind":["lib"]},"executable":null}"#;
        let other = r#"{"reason":"compiler-artifact","target":{"name":"tool","kind":["bin"]},"executable":"/t/debug/tool"}"#;
        let done = r#"{"reason":"build-finished","success":true}"#;
        assert_eq!(
            executable_in(ours, "demo"),
            Some(PathBuf::from("/t/debug/demo"))
        );
        for line in [lib, other, done, "not json"] {
            assert_eq!(executable_in(line, "demo"), None, "{line}");
        }
    }
}
