//! [Daytona](https://daytona.io) sandbox backend for Krusta.
//!
//! [`DaytonaProvider`] implements [`SandboxProvider`](krusta_core::connector::SandboxProvider)
//! and [`DaytonaSandbox`] implements [`Sandbox`](krusta_core::connector::Sandbox) over
//! Daytona's HTTP API (Daytona has no official Rust SDK):
//!
//! - `create`: `POST /sandbox` on the API (`DAYTONA_API_URL`, default
//!   `https://app.daytona.io/api`), then `GET /sandbox/{id}` until the state is `started`.
//! - `exec`, `write_file`, `read_file`: the sandbox's toolbox API at its
//!   `toolboxProxyUrl` (sessions, `files/bulk-upload`, `files/download`).
//! - `destroy`: `DELETE /sandbox/{id}`; a 404 counts as success.
//!
//! See [`DaytonaSandbox`] for how argv, timeouts and exit codes map to Daytona, and the
//! `api` module docs in the source for the HTTP error mapping (401/403 `unauthorized`,
//! 404 `not_found`, 429 `rate_limited`, 5xx and network errors `backend`).
//!
//! HTTPS uses `rustls` with the operating system's certificate store (no OpenSSL).
//!
//! # Example
//!
//! ```no_run
//! use krusta_core::connector::{ExecRequest, SandboxProvider, SandboxSpec};
//! use krusta_daytona::DaytonaProvider;
//!
//! # async fn run() -> krusta_core::Result<()> {
//! // Reads DAYTONA_API_KEY, and optionally DAYTONA_API_URL and DAYTONA_TARGET.
//! let provider = DaytonaProvider::from_env()?;
//! let sandbox = provider.create(&SandboxSpec::default()).await?;
//! let output = sandbox
//!     .exec(&ExecRequest {
//!         command: vec!["echo".into(), "hello".into()],
//!         cwd: None,
//!         timeout: Some(std::time::Duration::from_secs(30)),
//!     })
//!     .await?;
//! assert_eq!(output.stdout.trim_end(), "hello");
//! sandbox.write_file("/tmp/data/hello.txt", b"hi").await?;
//! assert_eq!(sandbox.read_file("/tmp/data/hello.txt").await?, b"hi");
//! sandbox.destroy().await?;
//! # Ok(())
//! # }
//! ```

mod api;
mod config;
mod sandbox;
mod shell;

pub use config::{DEFAULT_API_URL, DaytonaConfig, ImageSource};
pub use sandbox::{DaytonaProvider, DaytonaSandbox};
