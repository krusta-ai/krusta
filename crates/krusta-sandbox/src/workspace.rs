//! [`Workspace`]: which sandbox a tool call runs in, and the directory it may touch.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use krusta_core::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta_core::id::{RunId, ThreadId};
use krusta_core::tool::{Tool, ToolContext};
use krusta_core::{Error, ErrorCode, Result};
use tokio::sync::Mutex;

use crate::path;
use crate::tools::{ExecuteCode, Language, ListDir, ReadFile, Search, WriteFile};

/// Default [`WorkspaceBuilder::root`]: `workspace`, relative to the sandbox's initial
/// working directory (the home directory on Daytona, so `/home/daytona/workspace`).
///
/// Relative because the default user of most sandbox images (Daytona's included) is not
/// root and cannot create `/workspace`. Set an absolute root such as `/workspace` on images
/// where the user can create it.
pub const DEFAULT_ROOT: &str = "workspace";

/// Directory, under the workspace root, where `execute_code` writes its scripts.
pub(crate) const SCRIPT_DIR: &str = ".krusta/exec";

/// Time limit for the commands the file tools run (`realpath`, `find`, `grep`, ...).
const FS_COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a sandbox lives, which decides which tool calls share it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Lifecycle {
    /// One sandbox per thread, shared by every run of the thread, so files and installed
    /// packages survive between turns. A run without a thread gets its own sandbox, keyed
    /// by its run id. Destroy it with [`Workspace::destroy_thread`] (or
    /// [`Workspace::destroy_run`] for a run without a thread).
    #[default]
    PerThread,
    /// One sandbox per run, even when runs share a thread. Destroy it with
    /// [`Workspace::destroy_run`] when the run ends.
    PerRun,
}

/// Which sandbox a call maps to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Key {
    Thread(ThreadId),
    Run(RunId),
}

/// A started sandbox with its resolved workspace root.
pub(crate) struct Live {
    pub(crate) sandbox: Box<dyn Sandbox>,
    /// The root after `realpath`: absolute, normalized, without symlinks.
    pub(crate) root: String,
}

enum Slot {
    /// Not created yet, or the last creation failed.
    Empty,
    Live(Arc<Live>),
    /// Destroyed while a call was waiting for it.
    Closed,
}

struct Registry {
    shut_down: bool,
    slots: HashMap<Key, Arc<Mutex<Slot>>>,
}

/// Limits applied by the tools. Validated by [`WorkspaceBuilder::build`].
#[derive(Debug, Clone)]
pub(crate) struct Limits {
    pub(crate) default_timeout: Duration,
    pub(crate) max_timeout: Duration,
    pub(crate) max_output_bytes: usize,
    pub(crate) max_file_bytes: usize,
    pub(crate) max_list_entries: usize,
    pub(crate) max_search_matches: usize,
}

struct Inner {
    provider: Arc<dyn SandboxProvider>,
    spec: SandboxSpec,
    root: String,
    lifecycle: Lifecycle,
    limits: Limits,
    interpreters: HashMap<Language, Vec<String>>,
    registry: Mutex<Registry>,
}

/// Sandboxes for the tools of one agent, created lazily and keyed by thread or run.
///
/// Cheap to clone (an `Arc` inside); every clone shares the same sandboxes. The first tool
/// call for a thread (or run, see [`Lifecycle`]) creates the sandbox and its root directory;
/// concurrent first calls wait for one creation instead of starting several.
///
/// # Cleanup
///
/// Sandboxes cost money on hosted providers. Call [`destroy_run`](Self::destroy_run) or
/// [`destroy_thread`](Self::destroy_thread) when work ends and [`shutdown`](Self::shutdown)
/// before the process exits. **Dropping a `Workspace` without `shutdown` leaks its
/// sandboxes**: destroying is async and cannot run in `Drop`. Configure the provider's own
/// expiry as a backstop (Daytona's `auto_stop_minutes` and `auto_delete_minutes`).
///
/// # Security
///
/// The sandbox is the isolation boundary: `execute_code` runs whatever the model writes,
/// inside it, with the sandbox user's rights. The file tools additionally keep the model
/// inside the workspace root: paths are normalized, `..` escapes are refused, and symlinks
/// are resolved with `realpath` inside the sandbox before use. That confinement is a
/// guardrail, not a boundary, when `execute_code` is also offered, since code can read any
/// file the sandbox user can. For the same reason the check and the use of a path are not
/// atomic: code running concurrently in the sandbox could swap a directory for a symlink
/// in between. With only the file tools, which cannot create symlinks, that cannot happen.
#[derive(Clone)]
pub struct Workspace {
    inner: Arc<Inner>,
}

impl fmt::Debug for Workspace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Workspace")
            .field("root", &self.inner.root)
            .field("lifecycle", &self.inner.lifecycle)
            .field("spec", &self.inner.spec)
            .field("limits", &self.inner.limits)
            .finish_non_exhaustive()
    }
}

impl Workspace {
    /// Starts building a workspace whose sandboxes come from `provider`.
    pub fn builder(provider: Arc<dyn SandboxProvider>) -> WorkspaceBuilder {
        WorkspaceBuilder::new(provider)
    }

    /// The configured root, as given to [`WorkspaceBuilder::root`].
    pub fn root(&self) -> &str {
        &self.inner.root
    }

    /// The configured lifecycle.
    pub fn lifecycle(&self) -> Lifecycle {
        self.inner.lifecycle
    }

    /// Every tool: `execute_code`, `read_file`, `write_file`, `list_dir` and `search`.
    pub fn tools(&self) -> Vec<Arc<dyn Tool>> {
        let mut tools = vec![Arc::new(ExecuteCode::new(self.clone())) as Arc<dyn Tool>];
        tools.extend(self.file_tools());
        tools
    }

    /// The file tools only (`read_file`, `write_file`, `list_dir`, `search`), for agents
    /// that must not run code.
    pub fn file_tools(&self) -> Vec<Arc<dyn Tool>> {
        vec![
            Arc::new(ReadFile::new(self.clone())),
            Arc::new(WriteFile::new(self.clone())),
            Arc::new(ListDir::new(self.clone())),
            Arc::new(Search::new(self.clone())),
        ]
    }

    /// Destroys the sandbox of `thread`, if there is one. The thread's next tool call
    /// creates a fresh one. Calls running in it fail.
    pub async fn destroy_thread(&self, thread: &ThreadId) -> Result<()> {
        self.destroy(&Key::Thread(thread.clone())).await
    }

    /// Destroys the sandbox of `run`, if there is one: the run's sandbox under
    /// [`Lifecycle::PerRun`], or that of a run without a thread under
    /// [`Lifecycle::PerThread`].
    pub async fn destroy_run(&self, run: &RunId) -> Result<()> {
        self.destroy(&Key::Run(run.clone())).await
    }

    /// Destroys every sandbox and refuses new ones: later tool calls fail with
    /// `conflict`. Tries every sandbox and returns the first error.
    pub async fn shutdown(&self) -> Result<()> {
        let slots: Vec<_> = {
            let mut registry = self.inner.registry.lock().await;
            registry.shut_down = true;
            registry.slots.drain().map(|(_, slot)| slot).collect()
        };
        let mut first_error = None;
        for slot in slots {
            if let Err(err) = close(&slot).await {
                first_error.get_or_insert(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn destroy(&self, key: &Key) -> Result<()> {
        let slot = self.inner.registry.lock().await.slots.remove(key);
        match slot {
            Some(slot) => close(&slot).await,
            None => Ok(()),
        }
    }

    fn key(&self, ctx: &ToolContext) -> Key {
        match (self.inner.lifecycle, &ctx.thread_id) {
            (Lifecycle::PerThread, Some(thread)) => Key::Thread(thread.clone()),
            (Lifecycle::PerThread, None) | (Lifecycle::PerRun, _) => Key::Run(ctx.run_id.clone()),
        }
    }

    pub(crate) fn limits(&self) -> &Limits {
        &self.inner.limits
    }

    /// The argv that runs a script of `language` (the script path is appended).
    pub(crate) fn interpreter(&self, language: Language) -> Vec<String> {
        self.inner
            .interpreters
            .get(&language)
            .cloned()
            .unwrap_or_else(|| language.default_interpreter())
    }

    /// The sandbox for `ctx`, created on first use.
    pub(crate) async fn sandbox(&self, ctx: &ToolContext) -> Result<Arc<Live>> {
        let slot = {
            let mut registry = self.inner.registry.lock().await;
            if registry.shut_down {
                return Err(Error::conflict("the workspace is shut down"));
            }
            Arc::clone(
                registry
                    .slots
                    .entry(self.key(ctx))
                    .or_insert_with(|| Arc::new(Mutex::new(Slot::Empty))),
            )
        };
        // Held across creation so that concurrent first calls create a single sandbox.
        let mut slot = slot.lock().await;
        match &*slot {
            Slot::Live(live) => Ok(Arc::clone(live)),
            Slot::Closed => Err(Error::conflict("the sandbox was destroyed")),
            Slot::Empty => {
                let live = Arc::new(self.create().await?);
                *slot = Slot::Live(Arc::clone(&live));
                Ok(live)
            }
        }
    }

    /// Creates a sandbox and its root. Destroys it again when the root cannot be set up.
    async fn create(&self) -> Result<Live> {
        let sandbox = self.inner.provider.create(&self.inner.spec).await?;
        match self.prepare_root(sandbox.as_ref()).await {
            Ok(root) => Ok(Live { sandbox, root }),
            Err(err) => {
                // The setup error matters more than a failed cleanup.
                let _ = sandbox.destroy().await;
                Err(err)
            }
        }
    }

    async fn prepare_root(&self, sandbox: &dyn Sandbox) -> Result<String> {
        let root = &self.inner.root;
        let out = run(sandbox, &["mkdir", "-p", "--", root], None).await?;
        check_success(&out, "create the workspace root")?;
        let out = run(sandbox, &["realpath", "-e", "-z", "--", root], None).await?;
        check_success(&out, "resolve the workspace root")?;
        let resolved = out.stdout.trim_end_matches('\0');
        if !resolved.starts_with('/') || path::normalize(resolved) != resolved {
            return Err(Error::new(
                ErrorCode::Backend,
                format!("`realpath` returned an unexpected root {resolved:?}"),
            ));
        }
        Ok(resolved.to_owned())
    }

    /// Resolves a path from the model to an absolute path inside the workspace, following
    /// symlinks inside the sandbox. Fails with `invalid_input` when it leaves the root.
    pub(crate) async fn resolve(&self, live: &Live, input: &str) -> Result<String> {
        let candidate = path::candidate(&live.root, input)?;
        let out = run(
            live.sandbox.as_ref(),
            &["realpath", "-m", "-z", "--", &candidate],
            None,
        )
        .await?;
        check_success(&out, "resolve the path")?;
        let resolved = out.stdout.trim_end_matches('\0');
        // `realpath -m` output is absolute and normalized; checking again costs nothing and
        // keeps a misbehaving sandbox from smuggling `..` past `is_within`.
        if path::normalize(resolved) == resolved && path::is_within(&live.root, resolved) {
            Ok(resolved.to_owned())
        } else {
            Err(path::outside(input))
        }
    }

    /// Runs a file-tool command in the sandbox of `live`.
    pub(crate) async fn run_fs(&self, live: &Live, argv: &[&str]) -> Result<ExecOutput> {
        let out = run(live.sandbox.as_ref(), argv, Some(&live.root)).await?;
        if out.exit_code.is_none() {
            return Err(Error::new(
                ErrorCode::Timeout,
                format!("`{}` did not finish in time", argv.first().unwrap_or(&"")),
            ));
        }
        Ok(out)
    }
}

/// Marks `slot` closed and destroys its sandbox. Waits for a creation in progress.
async fn close(slot: &Mutex<Slot>) -> Result<()> {
    let previous = std::mem::replace(&mut *slot.lock().await, Slot::Closed);
    match previous {
        Slot::Live(live) => live.sandbox.destroy().await,
        Slot::Empty | Slot::Closed => Ok(()),
    }
}

async fn run(sandbox: &dyn Sandbox, argv: &[&str], cwd: Option<&str>) -> Result<ExecOutput> {
    sandbox
        .exec(&ExecRequest {
            command: argv.iter().map(|&arg| arg.to_owned()).collect(),
            cwd: cwd.map(str::to_owned),
            timeout: Some(FS_COMMAND_TIMEOUT),
        })
        .await
}

fn check_success(out: &ExecOutput, what: &str) -> Result<()> {
    match out.exit_code {
        Some(0) => Ok(()),
        Some(code) => Err(Error::new(
            ErrorCode::Backend,
            format!("could not {what} (exit {code}): {}", out.stderr.trim()),
        )),
        None => Err(Error::new(
            ErrorCode::Timeout,
            format!("could not {what}: timed out"),
        )),
    }
}

/// Builds a [`Workspace`]. See [`Workspace::builder`].
///
/// Defaults: root [`DEFAULT_ROOT`], [`Lifecycle::PerThread`], default spec, code timeout
/// 30 s (at most 300 s), 64 KiB of output per stream, 1 MiB files, 1000 directory entries,
/// 200 search matches.
pub struct WorkspaceBuilder {
    provider: Arc<dyn SandboxProvider>,
    spec: SandboxSpec,
    root: String,
    lifecycle: Lifecycle,
    limits: Limits,
    interpreters: HashMap<Language, Vec<String>>,
}

impl fmt::Debug for WorkspaceBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkspaceBuilder")
            .field("root", &self.root)
            .field("lifecycle", &self.lifecycle)
            .field("spec", &self.spec)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl WorkspaceBuilder {
    fn new(provider: Arc<dyn SandboxProvider>) -> Self {
        Self {
            provider,
            spec: SandboxSpec::default(),
            root: DEFAULT_ROOT.to_owned(),
            lifecycle: Lifecycle::default(),
            limits: Limits {
                default_timeout: Duration::from_secs(30),
                max_timeout: Duration::from_secs(300),
                max_output_bytes: 64 * 1024,
                max_file_bytes: 1024 * 1024,
                max_list_entries: 1000,
                max_search_matches: 200,
            },
            interpreters: HashMap::new(),
        }
    }

    /// What sandbox to create (image, environment).
    #[must_use]
    pub fn spec(mut self, spec: SandboxSpec) -> Self {
        self.spec = spec;
        self
    }

    /// Directory the tools work in, created with `mkdir -p` when the sandbox starts. An
    /// absolute path, or a path relative to the sandbox's initial working directory.
    #[must_use]
    pub fn root(mut self, root: impl Into<String>) -> Self {
        self.root = root.into();
        self
    }

    /// Which calls share a sandbox.
    #[must_use]
    pub fn lifecycle(mut self, lifecycle: Lifecycle) -> Self {
        self.lifecycle = lifecycle;
        self
    }

    /// Time limit of `execute_code` when the model gives none.
    #[must_use]
    pub fn default_timeout(mut self, timeout: Duration) -> Self {
        self.limits.default_timeout = timeout;
        self
    }

    /// Largest time limit the model may ask `execute_code` for; larger requests are capped.
    #[must_use]
    pub fn max_timeout(mut self, timeout: Duration) -> Self {
        self.limits.max_timeout = timeout;
        self
    }

    /// Bytes of stdout, and separately of stderr, returned by `execute_code`. Longer output
    /// is cut at a UTF-8 character boundary and flagged `truncated`.
    #[must_use]
    pub fn max_output_bytes(mut self, bytes: usize) -> Self {
        self.limits.max_output_bytes = bytes;
        self
    }

    /// Largest file `read_file` reads and `write_file` writes, and largest `execute_code`
    /// source.
    #[must_use]
    pub fn max_file_bytes(mut self, bytes: usize) -> Self {
        self.limits.max_file_bytes = bytes;
        self
    }

    /// Entries returned by `list_dir`.
    #[must_use]
    pub fn max_list_entries(mut self, entries: usize) -> Self {
        self.limits.max_list_entries = entries;
        self
    }

    /// Matches returned by `search`.
    #[must_use]
    pub fn max_search_matches(mut self, matches: usize) -> Self {
        self.limits.max_search_matches = matches;
        self
    }

    /// Replaces the program that runs `language` scripts. `argv` gets the script path
    /// appended, for example `["python3", "-I"]` runs `python3 -I <script>`. Defaults are
    /// in [`Language`].
    #[must_use]
    pub fn interpreter(mut self, language: Language, argv: Vec<String>) -> Self {
        self.interpreters.insert(language, argv);
        self
    }

    /// Validates the settings. Creates no sandbox.
    pub fn build(self) -> Result<Workspace> {
        if self.root.trim().is_empty() || self.root.contains('\0') {
            return Err(Error::invalid_input(
                "workspace root must be non-empty and without NUL bytes",
            ));
        }
        let limits = &self.limits;
        if limits.default_timeout.is_zero() || limits.default_timeout > limits.max_timeout {
            return Err(Error::invalid_input(
                "default timeout must be positive and at most the max timeout",
            ));
        }
        if [
            limits.max_output_bytes,
            limits.max_file_bytes,
            limits.max_list_entries,
            limits.max_search_matches,
        ]
        .contains(&0)
        {
            return Err(Error::invalid_input("workspace limits must be positive"));
        }
        if self
            .interpreters
            .values()
            .any(|argv| argv.is_empty() || argv.iter().any(|arg| arg.contains('\0')))
        {
            return Err(Error::invalid_input(
                "an interpreter needs a program and no NUL bytes",
            ));
        }
        Ok(Workspace {
            inner: Arc::new(Inner {
                provider: self.provider,
                spec: self.spec,
                root: self.root,
                lifecycle: self.lifecycle,
                limits: self.limits,
                interpreters: self.interpreters,
                registry: Mutex::new(Registry {
                    shut_down: false,
                    slots: HashMap::new(),
                }),
            }),
        })
    }
}
