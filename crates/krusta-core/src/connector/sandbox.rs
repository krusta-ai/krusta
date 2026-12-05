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

/// Result of a command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ExecOutput {
    /// Exit code. `None` when killed (timeout, signal).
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
