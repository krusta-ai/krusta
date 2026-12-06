use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::id::SandboxId;

/// What sandbox to create.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SandboxSpec {
    /// Base image or snapshot, provider-specific. `None` uses the provider default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// Environment variables.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

/// A command to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecRequest {
    /// Program and arguments. Not passed through a shell.
    pub command: Vec<String>,
    /// Working directory.
    pub cwd: Option<String>,
    /// Kill the command after this long.
    pub timeout: Option<Duration>,
}

impl ExecRequest {
    /// A command with no working directory and no timeout.
    ///
    /// ```
    /// use krusta_core::connector::ExecRequest;
    ///
    /// let request = ExecRequest::new(["echo", "hi"]);
    /// assert_eq!(request.command, ["echo", "hi"]);
    /// assert_eq!(request.cwd, None);
    /// ```
    pub fn new<I, S>(command: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            command: command.into_iter().map(Into::into).collect(),
            cwd: None,
            timeout: None,
        }
    }
}

/// Result of a command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecOutput {
    /// Exit code. `None` when the command was killed at its timeout, or by a signal when
    /// the backend can tell (a backend that only sees the shell's status may report
    /// `128 + signal` instead; see [`Sandbox`]).
    pub exit_code: Option<i32>,
    /// Standard output, lossily decoded as UTF-8.
    pub stdout: String,
    /// Standard error, lossily decoded as UTF-8.
    pub stderr: String,
}

/// Creates sandboxes (Daytona, Docker, Cloudflare Containers, E2B, ...).
#[async_trait]
pub trait SandboxProvider: Send + Sync {
    /// Creates and starts a sandbox.
    async fn create(&self, spec: &SandboxSpec) -> Result<Box<dyn Sandbox>>;
}

/// A live, isolated environment for running untrusted code.
///
/// # Contract (checked by `krusta_testkit::sandbox`)
///
/// - `exec` runs `command` as argv, without a shell, with the spec's `env` and in `cwd`
///   when given. A command that exits non-zero is `Ok` with its exit code, not an error.
/// - `stdout` and `stderr` of a finished command are what it printed, byte for byte (before
///   lossy UTF-8 decoding): nothing is added, trimmed or merged.
/// - A command still running after `timeout` is killed and returns `exit_code: None`.
/// - A command killed by a signal *inside* the sandbox should return `exit_code: None`.
///   Allowed variation: a backend that only sees the exit status of a shell (Daytona) may
///   return what the shell reports, `128 + signal`, and says so in its docs. Callers must
///   accept both `None` and `128 + signal` for a command killed by a signal.
/// - `write_file` creates parent directories; `read_file` of a missing file fails with
///   `not_found`.
/// - `destroy` is idempotent.
#[async_trait]
pub trait Sandbox: Send + Sync {
    /// Its id.
    fn id(&self) -> &SandboxId;
    /// Runs a command and waits for it.
    async fn exec(&self, request: &ExecRequest) -> Result<ExecOutput>;
    /// Writes a file, creating parent directories.
    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<()>;
    /// Reads a file. A missing file is a `not_found` error.
    async fn read_file(&self, path: &str) -> Result<Vec<u8>>;
    /// Stops and deletes the sandbox. Idempotent.
    async fn destroy(&self) -> Result<()>;
}
