//! [`DaytonaProvider`] and [`DaytonaSandbox`].

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use krusta_core::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta_core::id::SandboxId;
use krusta_core::{Error, ErrorCode, Result};
use reqwest::Method;
use reqwest::multipart::{Form, Part};
use serde_json::json;
use tokio::time::Instant;

use crate::api::{
    Api, BuildInfo, CommandDto, CommandLogs, CreateSandbox, SDK_COMPAT_VERSION, SandboxDto,
    SandboxState, SessionExecResponse, path_segment,
};
use crate::config::{DaytonaConfig, ImageSource};
use crate::shell;

/// First delay between two polls of the sandbox state.
const START_POLL_MIN: Duration = Duration::from_millis(250);
/// Longest delay between two polls of the sandbox state.
const START_POLL_MAX: Duration = Duration::from_secs(2);
/// First delay between two polls of a running command.
const EXEC_POLL_MIN: Duration = Duration::from_millis(50);
/// Longest delay between two polls of a running command.
const EXEC_POLL_MAX: Duration = Duration::from_secs(1);

/// Creates Daytona sandboxes through the Daytona REST API.
///
/// Every sandbox gets the configured labels (`krusta=true` by default) and auto-stop /
/// auto-delete intervals, so a sandbox the program forgot to [`destroy`](Sandbox::destroy)
/// is stopped and deleted by Daytona instead of burning credits.
#[derive(Debug, Clone)]
pub struct DaytonaProvider {
    config: DaytonaConfig,
    api: Api,
}

impl DaytonaProvider {
    /// Builds a provider from explicit settings.
    ///
    /// Fails with `invalid_input` when a timeout or `max_response_bytes` is zero, or
    /// `api_url` is not an `http` or `https` URL.
    pub fn new(config: DaytonaConfig) -> Result<Self> {
        let api = Api::new(&config)?;
        Ok(Self { config, api })
    }

    /// Builds a provider from `DAYTONA_API_KEY`, `DAYTONA_API_URL` and `DAYTONA_TARGET`.
    pub fn from_env() -> Result<Self> {
        Self::new(DaytonaConfig::from_env()?)
    }

    /// The settings in use.
    pub fn config(&self) -> &DaytonaConfig {
        &self.config
    }

    fn create_body(&self, spec: &SandboxSpec) -> CreateSandbox {
        let (snapshot, build_info) = match (spec.image.as_ref(), self.config.image_source) {
            (None, _) => (None, None),
            (Some(name), ImageSource::Snapshot) => (Some(name.clone()), None),
            (Some(image), ImageSource::ContainerImage) => (
                None,
                Some(BuildInfo {
                    dockerfile_content: format!("FROM {image}\n"),
                }),
            ),
        };
        CreateSandbox {
            snapshot,
            env: spec.env.clone(),
            labels: self.config.labels.clone(),
            target: self.config.target.clone(),
            auto_stop_interval: self.config.auto_stop_minutes,
            auto_delete_interval: self.config.auto_delete_minutes,
            build_info,
        }
    }

    /// Polls until the sandbox is `started`, with exponential backoff.
    async fn wait_started(&self, mut sandbox: SandboxDto) -> Result<SandboxDto> {
        let deadline = Instant::now() + self.config.start_timeout;
        let mut delay = START_POLL_MIN;
        loop {
            match sandbox.state {
                Some(SandboxState::Started) => return Ok(sandbox),
                Some(state @ (SandboxState::Error | SandboxState::BuildFailed)) => {
                    let reason = sandbox.error_reason.as_deref().unwrap_or("no reason given");
                    return Err(Error::new(
                        ErrorCode::Backend,
                        format!(
                            "Daytona sandbox {} failed to start ({state:?}): {reason}",
                            sandbox.id
                        ),
                    ));
                }
                Some(SandboxState::Destroying | SandboxState::Destroyed) => {
                    return Err(Error::new(
                        ErrorCode::Backend,
                        format!(
                            "Daytona sandbox {} was destroyed while starting",
                            sandbox.id
                        ),
                    ));
                }
                Some(SandboxState::Pending) | None => {}
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::timeout(format!(
                    "Daytona sandbox {} did not start within {:?}",
                    sandbox.id, self.config.start_timeout
                )));
            }
            tokio::time::sleep(delay.min(deadline - now)).await;
            delay = (delay * 2).min(START_POLL_MAX);
            sandbox = self.api.get_sandbox(&sandbox.id).await?;
        }
    }

    async fn finish_create(&self, created: SandboxDto) -> Result<DaytonaSandbox> {
        // A malformed id is Daytona's fault, not the caller's.
        let id = SandboxId::try_from(created.id.as_str()).map_err(|err| {
            Error::new(
                ErrorCode::Backend,
                format!("Daytona returned an invalid sandbox id {:?}", created.id),
            )
            .with_source(err)
        })?;
        let started = self.wait_started(created).await?;
        let proxy = match started.toolbox_proxy_url.filter(|u| !u.is_empty()) {
            Some(url) => url,
            None => self.api.toolbox_proxy_url(id.as_str()).await?,
        };
        Ok(DaytonaSandbox {
            toolbox: format!(
                "{}/{}",
                proxy.trim_end_matches('/'),
                path_segment(id.as_str())?
            ),
            id,
            api: self.api.clone(),
            destroyed: AtomicBool::new(false),
        })
    }
}

#[async_trait]
impl SandboxProvider for DaytonaProvider {
    /// Creates a sandbox and waits until it is `started`.
    ///
    /// `spec.image` is a snapshot name or a container image depending on
    /// [`DaytonaConfig::image_source`]; `None` uses Daytona's default snapshot. If the
    /// sandbox does not start (error state or `start_timeout`), it is deleted before the
    /// error is returned. If the returned future is dropped after Daytona created the
    /// sandbox but before it started, the sandbox is deleted in a spawned task.
    async fn create(&self, spec: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
        // The image ends up in a Dockerfile (`FROM <image>`): whitespace or control
        // characters would let it add instructions.
        if let Some(image) = &spec.image
            && (image.is_empty() || image.chars().any(|c| c.is_whitespace() || c.is_control()))
        {
            return Err(Error::invalid_input(format!(
                "invalid image reference {image:?}"
            )));
        }
        let created = self.api.create_sandbox(&self.create_body(spec)).await?;
        // Armed as soon as the sandbox exists: if this future is dropped while it starts
        // (tool timeout, cancelled run), the guard still deletes it.
        let guard = SandboxGuard {
            api: self.api.clone(),
            id: Some(created.id.clone()),
        };
        match self.finish_create(created).await {
            Ok(sandbox) => {
                guard.disarm();
                Ok(Box::new(sandbox))
            }
            Err(error) => {
                // Best effort: the original error matters more than a cleanup failure.
                guard.delete().await;
                Err(error)
            }
        }
    }
}

/// A running Daytona sandbox.
///
/// # How `exec` maps to Daytona
///
/// - Daytona only runs command *strings* through a shell, so every argv element is quoted
///   with POSIX single quotes (`'` becomes `'\''`): no expansion, globbing or splitting
///   happens. A program name that is also a shell builtin (`echo`, `pwd`, `printf`) runs
///   as the builtin, which behaves the same for ordinary arguments.
/// - Each call runs in a fresh toolbox *session* (`/process/session`), because the plain
///   `/process/execute` endpoint merges stdout and stderr. The command is started with
///   `runAsync` and polled until Daytona reports its exit code; stdout and stderr then come
///   from the command's logs. The session is deleted afterwards, also when the `exec`
///   future is dropped before it finishes (the delete then runs in a spawned task).
/// - `cwd` becomes `cd '<cwd>' && ...`; stdin is `/dev/null`.
/// - Daytona adds a newline to output that does not end with one. To return the bytes the
///   command printed, the command line ends by printing one newline on each stream, and
///   that newline is removed from the logs. A command stopped at its timeout never printed
///   it, so its partial output may end with a newline Daytona added.
/// - Output: the command's logs are read in one response of at most
///   [`DaytonaConfig::max_response_bytes`]; a command that printed more fails with
///   `backend` (cap the output inside the sandbox to get a partial result instead).
/// - Timeout: Daytona sessions have no server-side timeout, so the deadline is enforced
///   here. When it passes, the output so far is collected, the session is deleted (which
///   makes Daytona kill its processes) and `exit_code` is `None`. A command killed by a
///   signal *inside* the sandbox reports what the shell reports (`128 + signal`), not
///   `None`, because Daytona does not expose the signal.
#[derive(Debug)]
pub struct DaytonaSandbox {
    id: SandboxId,
    api: Api,
    /// `{toolboxProxyUrl}/{sandboxId}`.
    toolbox: String,
    destroyed: AtomicBool,
}

impl DaytonaSandbox {
    fn url(&self, path: &str) -> String {
        format!("{}{path}", self.toolbox)
    }

    async fn run_in_session(
        &self,
        session: &str,
        command: &str,
        timeout: Option<Duration>,
    ) -> Result<ExecOutput> {
        let deadline = timeout.map(|t| Instant::now() + t);
        let started: SessionExecResponse = self
            .api
            .send_json(
                self.api
                    .request(
                        Method::POST,
                        &self.url(&format!("/process/session/{session}/exec")),
                    )
                    .json(&json!({ "command": command, "runAsync": true, "async": true })),
            )
            .await?;
        let command_url = self.url(&format!(
            "/process/session/{session}/command/{}",
            path_segment(&started.cmd_id)?
        ));
        let mut delay = EXEC_POLL_MIN;
        let exit_code = loop {
            let status: CommandDto = self
                .api
                .send_json(self.api.request(Method::GET, &command_url))
                .await?;
            if let Some(code) = status.exit_code {
                break Some(code);
            }
            let wait = match deadline {
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        break None;
                    }
                    delay.min(deadline - now)
                }
                None => delay,
            };
            tokio::time::sleep(wait).await;
            delay = (delay * 2).min(EXEC_POLL_MAX);
        };
        let logs: CommandLogs = self
            .api
            .send_json(
                self.api
                    .request(Method::GET, &format!("{command_url}/logs"))
                    .header("X-Daytona-SDK-Version", SDK_COMPAT_VERSION),
            )
            .await?;
        // A finished command printed the sentinels (see `shell`); a killed one did not.
        let (stdout, stderr) = match exit_code {
            Some(_) => (
                shell::strip_sentinel(logs.stdout),
                shell::strip_sentinel(logs.stderr),
            ),
            None => (logs.stdout, logs.stderr),
        };
        Ok(ExecOutput {
            exit_code,
            stdout,
            stderr,
        })
    }
}

#[async_trait]
impl Sandbox for DaytonaSandbox {
    fn id(&self) -> &SandboxId {
        &self.id
    }

    async fn exec(&self, request: &ExecRequest) -> Result<ExecOutput> {
        let command = shell::command_line(&request.command, request.cwd.as_deref())?;
        let session = next_session_id();
        // Armed before the session exists: if this future is dropped from here on (tool
        // timeout, cancelled run), the guard still deletes the session and kills its command.
        let guard = SessionGuard {
            api: self.api.clone(),
            url: Some(self.url(&format!("/process/session/{session}"))),
        };
        self.api
            .send(
                self.api
                    .request(Method::POST, &self.url("/process/session"))
                    .json(&json!({ "sessionId": session })),
            )
            .await?;
        let result = self
            .run_in_session(&session, &command, request.timeout)
            .await;
        // Deleting the session also kills a command that is still running (timeout).
        let deleted = guard.delete().await;
        match (result, deleted) {
            // A command past its timeout must not keep running unnoticed.
            (Ok(out), Err(e)) if out.exit_code.is_none() => Err(e),
            (result, _) => result,
        }
    }

    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<()> {
        if path.is_empty() || path.ends_with('/') {
            return Err(Error::invalid_input(format!("invalid file path `{path}`")));
        }
        if let Some((parent, _)) = path.rsplit_once('/').filter(|(p, _)| !p.is_empty()) {
            self.api
                .send(
                    self.api
                        .request(Method::POST, &self.url("/files/folder"))
                        .query(&[("path", parent), ("mode", "755")]),
                )
                .await?;
        }
        let part = Part::bytes(bytes.to_vec())
            .file_name(path.to_owned())
            .mime_str("application/octet-stream")
            .map_err(Error::backend)?;
        let form = Form::new()
            .text("files[0].path", path.to_owned())
            .part("files[0].file", part);
        self.api
            .send(
                self.api
                    .request(Method::POST, &self.url("/files/bulk-upload"))
                    .multipart(form),
            )
            .await?;
        Ok(())
    }

    async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let response = self
            .api
            .send(
                self.api
                    .request(Method::GET, &self.url("/files/download"))
                    .query(&[("path", path)]),
            )
            .await
            .map_err(|e| match e.code() {
                ErrorCode::NotFound => Error::not_found("file", path),
                _ => e,
            })?;
        self.api.body(response).await
    }

    async fn destroy(&self) -> Result<()> {
        if self.destroyed.load(Ordering::Acquire) {
            return Ok(());
        }
        self.api.delete_sandbox(self.id.as_str()).await?;
        self.destroyed.store(true, Ordering::Release);
        Ok(())
    }
}

/// Deletes an exec session when dropped while `url` is still set.
///
/// `exec` calls [`delete`](Self::delete) to delete the session itself and see the result.
/// If the `exec` future is dropped before that request completes, `Drop` cannot await, so
/// it spawns the request on the current Tokio runtime instead (best effort: nobody is left
/// to see an error).
struct SessionGuard {
    api: Api,
    url: Option<String>,
}

impl SessionGuard {
    /// Deletes the session and disarms the guard once the request has completed.
    async fn delete(mut self) -> Result<()> {
        let Some(url) = self.url.clone() else {
            return Ok(());
        };
        let result = self.api.send(self.api.request(Method::DELETE, &url)).await;
        self.url = None;
        result.map(drop)
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Some(url) = self.url.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let api = self.api.clone();
            runtime.spawn(async move {
                let _ = api.send(api.request(Method::DELETE, &url)).await;
            });
        }
    }
}

/// Deletes a sandbox that `create` started when dropped while `id` is still set.
///
/// `create` disarms it once the sandbox is handed to the caller, and calls
/// [`delete`](Self::delete) when the sandbox fails to start. If the `create` future is
/// dropped before either happens, `Drop` spawns the delete on the current Tokio runtime
/// (best effort: nobody is left to see an error).
struct SandboxGuard {
    api: Api,
    id: Option<String>,
}

impl SandboxGuard {
    /// Keeps the sandbox: the caller owns it now.
    fn disarm(mut self) {
        self.id = None;
    }

    /// Deletes the sandbox, ignoring errors, and disarms the guard once the request has
    /// completed.
    async fn delete(mut self) {
        if let Some(id) = self.id.clone() {
            let _ = self.api.delete_sandbox(&id).await;
            self.id = None;
        }
    }
}

impl Drop for SandboxGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let api = self.api.clone();
            runtime.spawn(async move {
                let _ = api.delete_sandbox(&id).await;
            });
        }
    }
}

/// A session id unique within this process and very likely across processes.
fn next_session_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("krusta-{}-{nanos:x}-{n}", std::process::id())
}
