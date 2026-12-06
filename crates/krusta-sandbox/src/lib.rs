//! Code execution and workspace file tools for Krusta agents, on any
//! [`SandboxProvider`](krusta_core::connector::SandboxProvider) (Daytona, Docker, ...).
//!
//! A [`Workspace`] creates sandboxes lazily, one per thread or per run ([`Lifecycle`]), and
//! a root directory in each. Its [`tools`](Workspace::tools) are ordinary
//! [`Tool`](krusta_core::tool::Tool)s an agent can call:
//!
//! | Tool | Does |
//! |---|---|
//! | [`execute_code`](ExecuteCode) | runs Python, TypeScript, JavaScript or shell code |
//! | [`read_file`](ReadFile) | reads a UTF-8 file |
//! | [`write_file`](WriteFile) | creates or replaces a file, with parent directories |
//! | [`list_dir`](ListDir) | lists a directory, optionally recursively |
//! | [`search`](Search) | `grep -rnIE --devices=skip` over files, optionally filtered by a glob |
//!
//! # Security
//!
//! `execute_code` runs arbitrary code by design: **the sandbox is the isolation boundary**,
//! so only use providers that isolate (never run untrusted code on your own machine). The
//! file tools keep paths inside the workspace root: they refuse empty paths, NUL bytes and
//! `..` escapes, resolve symlinks with `realpath` inside the sandbox and refuse results
//! outside the root, and pass every value from the model as one argv element (or as a
//! positional parameter of a fixed shell script), never inside a shell line. When
//! `execute_code` is offered too, that confinement is a guardrail rather than a boundary,
//! since code can read anything the sandbox user can.
//!
//! Every output is capped inside the sandbox before the provider reads it, so a program or
//! a search that prints gigabytes never fills host memory. `execute_code` keeps its scripts
//! in a private `mktemp -d` directory outside the workspace root.
//!
//! The sandbox image needs `sh`, `mkdir`, `rm`, `mktemp`, `cut` and GNU `realpath`, `head`,
//! `timeout`, `find` and `grep` (Debian- and Ubuntu-based images, Daytona's default
//! included; Alpine needs `coreutils`, `findutils` and `grep`), plus the interpreters of the
//! languages used.
//!
//! # Cleanup
//!
//! Call [`Workspace::destroy_run`], [`Workspace::destroy_thread`] or
//! [`Workspace::shutdown`]; a sandbox whose destruction failed is retried by the next of
//! these calls. Creation and destruction run in their own tasks, so a cancelled tool call
//! does not lose a sandbox. Dropping a workspace leaks its sandboxes until the provider's
//! own expiry deletes them.
//!
//! # Example
//!
//! ```
//! use std::sync::Arc;
//!
//! use krusta_core::id::{RunId, ToolCallId};
//! use krusta_core::tool::ToolContext;
//! use krusta_sandbox::{Lifecycle, Workspace};
//! use serde_json::json;
//! # use krusta_core::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
//! # use krusta_core::id::SandboxId;
//! # use krusta_core::{Error, Result, async_trait};
//! # /// Runs commands on this machine. For the example only: it isolates nothing.
//! # struct Local;
//! # #[async_trait]
//! # impl SandboxProvider for Local {
//! #     async fn create(&self, _: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
//! #         Ok(Box::new(LocalSandbox(SandboxId::try_from("local")?)))
//! #     }
//! # }
//! # struct LocalSandbox(SandboxId);
//! # #[async_trait]
//! # impl Sandbox for LocalSandbox {
//! #     fn id(&self) -> &SandboxId { &self.0 }
//! #     async fn exec(&self, request: &ExecRequest) -> Result<ExecOutput> {
//! #         let mut command = tokio::process::Command::new(&request.command[0]);
//! #         command.args(&request.command[1..]).kill_on_drop(true);
//! #         if let Some(cwd) = &request.cwd { command.current_dir(cwd); }
//! #         let out = command.output().await.map_err(Error::backend)?;
//! #         Ok(ExecOutput {
//! #             exit_code: out.status.code(),
//! #             stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
//! #             stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
//! #         })
//! #     }
//! #     async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<()> {
//! #         let (path, bytes) = (std::path::PathBuf::from(path), bytes.to_vec());
//! #         tokio::task::spawn_blocking(move || {
//! #             std::fs::create_dir_all(path.parent().unwrap())?;
//! #             std::fs::write(path, bytes)
//! #         }).await.map_err(Error::backend)?.map_err(Error::backend)
//! #     }
//! #     async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
//! #         let path = path.to_owned();
//! #         tokio::task::spawn_blocking(move || std::fs::read(path))
//! #             .await.map_err(Error::backend)?.map_err(Error::backend)
//! #     }
//! #     async fn destroy(&self) -> Result<()> { Ok(()) }
//! # }
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<()> {
//! # let root = std::env::temp_dir().join(format!("krusta-doc-{}", std::process::id()));
//! # let root = root.to_str().unwrap().to_owned();
//! # let provider = Arc::new(Local);
//! // `provider` is any SandboxProvider, for example `krusta_daytona::DaytonaProvider`.
//! let workspace = Workspace::builder(provider)
//!     .root(root.as_str())
//!     .lifecycle(Lifecycle::PerRun)
//!     .build()?;
//! let tools = workspace.tools(); // Vec<Arc<dyn Tool>>, ready for an agent.
//!
//! // The agent calls them like this:
//! let run = RunId::generate();
//! let ctx = ToolContext::new(run.clone(), ToolCallId::generate());
//! let write = tools.iter().find(|t| t.spec().name.as_str() == "write_file").unwrap();
//! write.call(&ctx, json!({ "path": "hello.txt", "content": "olá" })).await?;
//!
//! let exec = tools.iter().find(|t| t.spec().name.as_str() == "execute_code").unwrap();
//! let out = exec
//!     .call(&ctx, json!({ "language": "shell", "code": "cat hello.txt" }))
//!     .await?;
//! assert_eq!(out["stdout"], "olá");
//! assert_eq!(out["exit_code"], 0);
//!
//! let read = tools.iter().find(|t| t.spec().name.as_str() == "read_file").unwrap();
//! let escape = read.call(&ctx, json!({ "path": "../../etc/passwd" })).await;
//! assert!(escape.is_err());
//!
//! workspace.destroy_run(&run).await?; // or `shutdown()` for every sandbox
//! # std::fs::remove_dir_all(&root).ok();
//! # Ok(())
//! # }
//! ```

mod path;
mod tools;
mod workspace;

pub use tools::{
    DirEntry, EntryKind, ExecuteCode, ExecuteCodeInput, ExecuteCodeOutput, Language, ListDir,
    ListDirInput, ListDirOutput, ReadFile, ReadFileInput, ReadFileOutput, Search, SearchInput,
    SearchMatch, SearchOutput, WriteFile, WriteFileInput, WriteFileOutput,
};
pub use workspace::{DEFAULT_ROOT, Lifecycle, Workspace, WorkspaceBuilder};
