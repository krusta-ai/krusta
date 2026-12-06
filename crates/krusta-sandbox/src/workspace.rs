//! [`Workspace`]: which sandbox a tool call runs in, and the directory it may touch.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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
    /// Private directory for `execute_code` scripts and their output, made with
    /// `mktemp -d` when the sandbox starts. Outside the root, so the file tools never show
    /// it and nothing the model does to the workspace can break `execute_code`.
    pub(crate) exec_dir: String,
}

enum Slot {
    /// Not created yet. A slot whose creation failed is removed from the registry.
    Empty,
    Live(Arc<Live>),
    /// Destroyed while a call was waiting for it.
    Closed,
}

struct Registry {
    shut_down: bool,
    slots: HashMap<Key, Arc<Mutex<Slot>>>,
    /// Sandboxes whose `destroy` failed, retried by the next `destroy_*` of their key and
    /// by [`Workspace::shutdown`].
    failed: Vec<(Key, Arc<Live>)>,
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
    /// Numbers `execute_code` runs, to name their files.
    next_exec: AtomicU64,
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
    /// `conflict`. Tries every sandbox and returns the first error. Sandboxes whose
    /// `destroy` failed stay known, so calling `shutdown` again retries them.
    pub async fn shutdown(&self) -> Result<()> {
        // One task for the whole drain: a caller cancelled halfway (dropped future,
        // timeout) does not lose the sandboxes not yet destroyed.
        let inner = Arc::clone(&self.inner);
        let task = tokio::spawn(async move {
            let (slots, failed) = {
                let mut registry = inner.registry.lock().await;
                registry.shut_down = true;
                let slots: Vec<_> = registry.slots.drain().collect();
                (slots, std::mem::take(&mut registry.failed))
            };
            let mut first_error = None;
            let closes = slots
                .into_iter()
                .map(|(key, slot)| (key, Some(slot), Vec::new()))
                .chain(
                    failed
                        .into_iter()
                        .map(|(key, live)| (key, None, vec![live])),
                );
            for (key, slot, pending) in closes {
                if let Err(err) = close(&inner, key, slot, pending).await {
                    first_error.get_or_insert(err);
                }
            }
            first_error.map_or(Ok(()), Err)
        });
        task.await.map_err(Error::backend)?
    }

    async fn destroy(&self, key: &Key) -> Result<()> {
        let (slot, failed) = {
            let mut registry = self.inner.registry.lock().await;
            let slot = registry.slots.remove(key);
            let (failed, others) = std::mem::take(&mut registry.failed)
                .into_iter()
                .partition(|(k, _)| k == key);
            registry.failed = others;
            let failed: Vec<_> = failed.into_iter().map(|(_, live)| live).collect();
            (slot, failed)
        };
        self.close(key.clone(), slot, failed).await
    }

    /// [`close`] in its own task, so that a caller cancelled halfway does not lose a
    /// sandbox.
    async fn close(
        &self,
        key: Key,
        slot: Option<Arc<Mutex<Slot>>>,
        pending: Vec<Arc<Live>>,
    ) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        let task = tokio::spawn(async move { close(&inner, key, slot, pending).await });
        task.await.map_err(Error::backend)?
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

    /// A fresh number for the files of one `execute_code` run.
    pub(crate) fn next_exec(&self) -> u64 {
        self.inner.next_exec.fetch_add(1, Ordering::Relaxed)
    }

    /// The sandbox for `ctx`, created on first use.
    pub(crate) async fn sandbox(&self, ctx: &ToolContext) -> Result<Arc<Live>> {
        let key = self.key(ctx);
        loop {
            let slot = {
                let mut registry = self.inner.registry.lock().await;
                if registry.shut_down {
                    return Err(Error::conflict("the workspace is shut down"));
                }
                Arc::clone(
                    registry
                        .slots
                        .entry(key.clone())
                        .or_insert_with(|| Arc::new(Mutex::new(Slot::Empty))),
                )
            };
            match &*slot.lock().await {
                Slot::Live(live) => return Ok(Arc::clone(live)),
                Slot::Closed => return Err(Error::conflict("the sandbox was destroyed")),
                Slot::Empty => {}
            }
            // Creation runs in its own task: when this call is cancelled (the agent gave
            // up, a timeout fired), the task still finishes and leaves the sandbox in the
            // slot, where `destroy_*` and `shutdown` find it, instead of dropping it alive.
            let task = tokio::spawn(self.clone().fill(key.clone(), slot));
            if let Some(result) = task.await.map_err(Error::backend)? {
                return result;
            }
            // The slot was removed after a failed creation: start over with a new one.
        }
    }

    /// Creates the sandbox of an empty `slot`. Holds the slot's lock throughout, so that
    /// concurrent first calls create a single sandbox. Returns `None` when `slot` is no
    /// longer the registered slot of `key`.
    async fn fill(self, key: Key, slot: Arc<Mutex<Slot>>) -> Option<Result<Arc<Live>>> {
        let mut guard = slot.lock().await;
        match &*guard {
            Slot::Live(live) => return Some(Ok(Arc::clone(live))),
            Slot::Closed => return Some(Err(Error::conflict("the sandbox was destroyed"))),
            Slot::Empty => {}
        }
        let registered = |registry: &Registry| {
            registry
                .slots
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, &slot))
        };
        if !registered(&*self.inner.registry.lock().await) {
            return None;
        }
        match self.create(&key).await {
            Ok(live) => {
                let live = Arc::new(live);
                *guard = Slot::Live(Arc::clone(&live));
                Some(Ok(live))
            }
            Err(err) => {
                let mut registry = self.inner.registry.lock().await;
                if registered(&registry) {
                    registry.slots.remove(&key);
                }
                Some(Err(err))
            }
        }
    }

    /// Creates a sandbox and its root. Destroys it again when the root cannot be set up;
    /// when that fails too, the sandbox goes to [`Registry::failed`] under `key`, for
    /// `destroy_*` and `shutdown` to retry.
    async fn create(&self, key: &Key) -> Result<Live> {
        let sandbox = self.inner.provider.create(&self.inner.spec).await?;
        match self.prepare(sandbox.as_ref()).await {
            Ok((root, exec_dir)) => Ok(Live {
                sandbox,
                root,
                exec_dir,
            }),
            Err(err) => {
                // The setup error matters more than a failed cleanup.
                if sandbox.destroy().await.is_err() {
                    let live = Live {
                        sandbox,
                        root: String::new(),
                        exec_dir: String::new(),
                    };
                    let mut registry = self.inner.registry.lock().await;
                    registry.failed.push((key.clone(), Arc::new(live)));
                }
                Err(err)
            }
        }
    }

    /// Creates the root and the script directory. Returns both, resolved.
    async fn prepare(&self, sandbox: &dyn Sandbox) -> Result<(String, String)> {
        let root = self.prepare_root(sandbox).await?;
        let out = run(sandbox, &["mktemp", "-d"]).await?;
        check_success(&out, "create the script directory")?;
        let exec_dir = out.stdout.trim_end_matches('\n');
        if !exec_dir.starts_with('/') || path::normalize(exec_dir) != exec_dir {
            return Err(Error::new(
                ErrorCode::Backend,
                format!("`mktemp` returned an unexpected directory {exec_dir:?}"),
            ));
        }
        Ok((root, exec_dir.to_owned()))
    }

    async fn prepare_root(&self, sandbox: &dyn Sandbox) -> Result<String> {
        let root = &self.inner.root;
        let out = run(sandbox, &["mkdir", "-p", "--", root]).await?;
        check_success(&out, "create the workspace root")?;
        let out = run(sandbox, &["realpath", "-e", "-z", "--", root]).await?;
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

    /// Runs a file-tool command in the sandbox of `live`. Without a working directory:
    /// every path is absolute, and the root may have been deleted by `execute_code`.
    pub(crate) async fn run_fs(&self, live: &Live, argv: &[&str]) -> Result<ExecOutput> {
        let out = run(live.sandbox.as_ref(), argv).await?;
        if out.exit_code.is_none() {
            return Err(Error::new(
                ErrorCode::Timeout,
                format!("`{}` did not finish in time", argv.first().unwrap_or(&"")),
            ));
        }
        Ok(out)
    }

    /// Runs the fixed POSIX shell `script` with `args` as its positional parameters (`$1`,
    /// ...). Values from the model only ever go in `args`, never into `script`.
    pub(crate) async fn run_script(
        &self,
        live: &Live,
        script: &str,
        args: &[&str],
    ) -> Result<ExecOutput> {
        let mut command = vec!["sh", "-c", script, "sh"];
        command.extend_from_slice(args);
        self.run_fs(live, &command).await
    }
}

/// Marks `slot` closed and destroys its sandbox, and the already closed `pending` ones.
/// Waits for a creation in progress. Sandboxes that fail to destroy go to
/// [`Registry::failed`] for a later retry. Callers run it in a task of its own.
async fn close(
    inner: &Inner,
    key: Key,
    slot: Option<Arc<Mutex<Slot>>>,
    mut pending: Vec<Arc<Live>>,
) -> Result<()> {
    if let Some(slot) = slot {
        let previous = std::mem::replace(&mut *slot.lock().await, Slot::Closed);
        if let Slot::Live(live) = previous {
            pending.push(live);
        }
    }
    let mut first_error = None;
    for live in pending {
        if let Err(err) = live.sandbox.destroy().await {
            inner.registry.lock().await.failed.push((key.clone(), live));
            first_error.get_or_insert(err);
        }
    }
    first_error.map_or(Ok(()), Err)
}

/// Runs `argv` without a working directory: callers pass absolute paths.
async fn run(sandbox: &dyn Sandbox, argv: &[&str]) -> Result<ExecOutput> {
    sandbox
        .exec(&ExecRequest {
            command: argv.iter().map(|&arg| arg.to_owned()).collect(),
            cwd: None,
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
/// 30 s (at most 300 s unless [`max_timeout`](Self::max_timeout) raises it), 64 KiB of output per stream, 1 MiB files, 1000 directory entries,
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
    pub fn interpreter(
        mut self,
        language: Language,
        argv: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.interpreters
            .insert(language, argv.into_iter().map(Into::into).collect());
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
                    failed: Vec::new(),
                }),
                next_exec: AtomicU64::new(0),
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::async_trait;
    use krusta_core::id::ToolCallId;

    /// A provider whose sandboxes never start.
    struct Failing;

    #[async_trait]
    impl SandboxProvider for Failing {
        async fn create(&self, _: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
            Err(Error::new(ErrorCode::Backend, "no capacity"))
        }
    }

    #[tokio::test]
    async fn failed_creation_leaves_no_slot() {
        let ws = Workspace::builder(Arc::new(Failing)).build().unwrap();
        let ctx = ToolContext::new(RunId::generate(), ToolCallId::generate());
        for _ in 0..3 {
            let err = ws.sandbox(&ctx).await.err().unwrap();
            assert_eq!(err.code(), ErrorCode::Backend);
        }
        assert!(ws.inner.registry.lock().await.slots.is_empty());
    }

    #[test]
    fn python_runs_isolated_by_default() {
        assert_eq!(Language::Python.default_interpreter(), ["python3", "-I"]);
    }

    #[test]
    fn typescript_sets_a_module_kind_ts_node_accepts() {
        assert_eq!(
            Language::TypeScript.default_interpreter(),
            [
                "ts-node",
                "--transpile-only",
                "--compilerOptions",
                r#"{"module":"commonjs"}"#
            ]
        );
    }
}
