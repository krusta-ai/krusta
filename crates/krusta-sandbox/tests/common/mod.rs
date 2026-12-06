//! A fake `SandboxProvider` that runs real local processes, for tests only.
//!
//! It isolates nothing: confinement comes from the workspace root, set to a fresh temporary
//! directory per test ([`TempDir`]). Counts creations and destructions so lifecycle tests
//! can check them.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    reason = "shared helpers; each test uses a subset; tests fail loudly on errors"
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use krusta_core::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta_core::id::SandboxId;
use krusta_core::{Error, ErrorCode, Result, async_trait};
use krusta_sandbox::Workspace;

/// A directory under the system temp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!(
            "krusta-sandbox-test-{}-{}-{nanos}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&path).unwrap();
        // The workspace compares against the resolved root, so hand out the canonical path.
        Self(std::fs::canonicalize(path).unwrap())
    }

    pub fn path(&self) -> &std::path::Path {
        &self.0
    }

    pub fn str(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Counters shared by a provider and its sandboxes.
#[derive(Default)]
pub struct Counters {
    pub created: AtomicUsize,
    pub destroyed: AtomicUsize,
    /// How many of the next `destroy` calls fail.
    pub failing_destroys: AtomicUsize,
    /// Largest stdout plus stderr an `exec` returned, in bytes.
    pub largest_output: AtomicUsize,
}

impl Counters {
    pub fn created(&self) -> usize {
        self.created.load(Ordering::SeqCst)
    }
    pub fn destroyed(&self) -> usize {
        self.destroyed.load(Ordering::SeqCst)
    }
    pub fn fail_next_destroys(&self, n: usize) {
        self.failing_destroys.store(n, Ordering::SeqCst);
    }
    /// Returns the largest output seen since the last call, and resets it.
    pub fn take_largest_output(&self) -> usize {
        self.largest_output.swap(0, Ordering::SeqCst)
    }
}

/// Creates [`LocalSandbox`]es.
#[derive(Default)]
pub struct LocalProvider {
    pub counters: Arc<Counters>,
    /// Slows `create` down, to widen race windows.
    pub create_delay: Duration,
    /// Slows every `exec` down, to widen race windows.
    pub exec_delay: Duration,
    /// Slows every `destroy` down, to widen race windows.
    pub destroy_delay: Duration,
    /// Replaces non-empty stderr with a message in another language, as a sandbox with a
    /// non-English locale would print.
    pub localized_stderr: bool,
}

#[async_trait]
impl SandboxProvider for LocalProvider {
    async fn create(&self, spec: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
        tokio::time::sleep(self.create_delay).await;
        let n = self.counters.created.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(LocalSandbox {
            id: SandboxId::try_from(format!("local-{n}"))?,
            spec: spec.clone(),
            counters: Arc::clone(&self.counters),
            destroyed: AtomicBool::new(false),
            exec_delay: self.exec_delay,
            destroy_delay: self.destroy_delay,
            localized_stderr: self.localized_stderr,
        }))
    }
}

/// Runs commands as local processes.
pub struct LocalSandbox {
    id: SandboxId,
    spec: SandboxSpec,
    counters: Arc<Counters>,
    destroyed: AtomicBool,
    exec_delay: Duration,
    destroy_delay: Duration,
    localized_stderr: bool,
}

impl LocalSandbox {
    fn check_alive(&self) -> Result<()> {
        if self.destroyed.load(Ordering::SeqCst) {
            Err(Error::conflict("sandbox destroyed"))
        } else {
            Ok(())
        }
    }

    async fn exec_now(&self, request: &ExecRequest) -> Result<ExecOutput> {
        self.check_alive()?;
        let (program, args) = request
            .command
            .split_first()
            .ok_or_else(|| Error::invalid_input("empty command"))?;
        let mut command = tokio::process::Command::new(program);
        command
            .args(args)
            .envs(&self.spec.env)
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true);
        if let Some(cwd) = &request.cwd {
            command.current_dir(cwd);
        }
        let output = command.output();
        let out = match request.timeout {
            Some(limit) => match tokio::time::timeout(limit, output).await {
                Ok(out) => out,
                Err(_) => {
                    return Ok(ExecOutput {
                        exit_code: None,
                        stdout: String::new(),
                        stderr: String::new(),
                    });
                }
            },
            None => output.await,
        };
        let out = match out {
            Ok(out) => out,
            // Like a shell: an unknown program exits 127.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(ExecOutput {
                    exit_code: Some(127),
                    stdout: String::new(),
                    stderr: format!("{program}: not found"),
                });
            }
            Err(e) => return Err(Error::backend(e)),
        };
        Ok(ExecOutput {
            exit_code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        })
    }
}

async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(std::io::Error::other)?
}

#[async_trait]
impl Sandbox for LocalSandbox {
    fn id(&self) -> &SandboxId {
        &self.id
    }

    async fn exec(&self, request: &ExecRequest) -> Result<ExecOutput> {
        tokio::time::sleep(self.exec_delay).await;
        let mut out = self.exec_now(request).await?;
        self.counters
            .largest_output
            .fetch_max(out.stdout.len() + out.stderr.len(), Ordering::SeqCst);
        if self.localized_stderr && !out.stderr.is_empty() {
            "Datei oder Verzeichnis nicht gefunden".clone_into(&mut out.stderr);
        }
        Ok(out)
    }

    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<()> {
        self.check_alive()?;
        let path = PathBuf::from(path);
        let bytes = bytes.to_vec();
        blocking(move || {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(path, bytes)
        })
        .await
        .map_err(Error::backend)
    }

    async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        self.check_alive()?;
        let owned = path.to_owned();
        blocking(move || std::fs::read(owned))
            .await
            .map_err(|e| match e.kind() {
                std::io::ErrorKind::NotFound => Error::not_found("file", path),
                _ => Error::new(ErrorCode::Backend, e.to_string()).with_source(e),
            })
    }

    async fn destroy(&self) -> Result<()> {
        tokio::time::sleep(self.destroy_delay).await;
        let failing = &self.counters.failing_destroys;
        // A compare-exchange loop instead of `fetch_update`, which is deprecated on
        // current stable while its replacement is newer than the MSRV.
        let mut current = failing.load(Ordering::SeqCst);
        let mut fail = false;
        while let Some(next) = current.checked_sub(1) {
            match failing.compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => {
                    fail = true;
                    break;
                }
                Err(actual) => current = actual,
            }
        }
        if fail {
            return Err(Error::new(ErrorCode::Backend, "destroy failed"));
        }
        if !self.destroyed.swap(true, Ordering::SeqCst) {
            self.counters.destroyed.fetch_add(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// A workspace over a [`LocalProvider`] rooted at `root`.
pub fn workspace(root: &TempDir) -> (Workspace, Arc<Counters>) {
    let provider = LocalProvider::default();
    let counters = Arc::clone(&provider.counters);
    let workspace = Workspace::builder(Arc::new(provider))
        .root(root.str())
        .build()
        .unwrap();
    (workspace, counters)
}

/// Whether `program` can be started.
pub fn has(program: &str) -> bool {
    std::process::Command::new(program)
        .arg("--version")
        .output()
        .is_ok()
}
