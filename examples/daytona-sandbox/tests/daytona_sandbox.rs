//! Runs the coding agent with a scripted model and a local stand-in for Daytona: the
//! workspace tools run real processes in a temporary directory. No API key, no network.
//!
//! The stand-in isolates nothing; it is only for tests whose code is written here.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use krusta::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta::id::SandboxId;
use krusta::prelude::*;
use krusta::sandbox::{Lifecycle, Workspace};
use krusta::serde_json::{Value, json};
use krusta_example_common::{Scripted, tool_results};
use krusta_example_daytona_sandbox::{coder, run_task, workspace};

/// Creates [`Local`] sandboxes and counts how many were created and are alive.
#[derive(Default)]
struct LocalProvider {
    created: AtomicUsize,
    alive: Arc<AtomicUsize>,
}

#[async_trait]
impl SandboxProvider for LocalProvider {
    async fn create(&self, _spec: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
        self.created.fetch_add(1, Ordering::SeqCst);
        self.alive.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Local {
            id: SandboxId::try_from("local")?,
            alive: Arc::clone(&self.alive),
        }))
    }
}

struct Local {
    id: SandboxId,
    alive: Arc<AtomicUsize>,
}

#[async_trait]
impl Sandbox for Local {
    fn id(&self) -> &SandboxId {
        &self.id
    }

    async fn exec(&self, request: &ExecRequest) -> Result<ExecOutput> {
        let (program, args) = request
            .command
            .split_first()
            .ok_or_else(|| Error::invalid_input("empty command"))?;
        let mut command = tokio::process::Command::new(program);
        command.args(args).kill_on_drop(true);
        if let Some(cwd) = &request.cwd {
            command.current_dir(cwd);
        }
        let out = command.output().await.map_err(Error::backend)?;
        Ok(ExecOutput {
            exit_code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        })
    }

    async fn write_file(&self, path: &str, bytes: &[u8]) -> Result<()> {
        let (path, bytes) = (PathBuf::from(path), bytes.to_vec());
        tokio::task::spawn_blocking(move || {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(path, bytes)
        })
        .await
        .map_err(Error::backend)?
        .map_err(Error::backend)
    }

    async fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || std::fs::read(path))
            .await
            .map_err(Error::backend)?
            .map_err(Error::backend)
    }

    async fn destroy(&self) -> Result<()> {
        self.alive.fetch_sub(1, Ordering::SeqCst);
        Ok(())
    }
}

/// A fresh directory under the system temp dir, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "krusta-example-{name}-{}-{}",
            std::process::id(),
            RunId::generate()
        ));
        std::fs::create_dir_all(&path).unwrap();
        // The workspace compares paths with `realpath`, so use the resolved one.
        Self(std::fs::canonicalize(path).unwrap())
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A per-run workspace on the local stand-in, rooted in `root`.
fn local_workspace(provider: Arc<LocalProvider>, root: &TempDir) -> Workspace {
    Workspace::builder(provider)
        .root(root.path())
        .lifecycle(Lifecycle::PerRun)
        .build()
        .unwrap()
}

/// The outputs of every tool call of `output`, in order.
fn outputs(output: &krusta::agent::AgentOutput) -> Vec<Value> {
    tool_results(output)
        .into_iter()
        .map(|(output, _)| output)
        .collect()
}

#[tokio::test]
async fn the_agent_writes_and_runs_code_then_the_sandbox_is_destroyed() {
    let root = TempDir::new("coder");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(Arc::clone(&provider), &root);
    let model = Scripted::new([
        Scripted::call(
            "write_file",
            json!({"path": "primes.sh", "content": "echo $((2 + 3 + 5 + 7))\n"}),
        )
        .unwrap(),
        Scripted::call(
            "execute_code",
            json!({"language": "shell", "code": "sh primes.sh"}),
        )
        .unwrap(),
        Scripted::answer("The sum of the primes below 10 is 17."),
    ]);
    let agent = coder(model.clone(), &workspace).unwrap();

    let output = run_task(&agent, &workspace, "Sum the primes below 10")
        .await
        .unwrap();

    assert_eq!(output.text, "The sum of the primes below 10 is 17.");
    let outputs = outputs(&output);
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[1]["exit_code"], 0);
    assert_eq!(outputs[1]["stdout"].as_str().unwrap().trim(), "17");
    // The file was written inside the workspace root.
    assert!(root.0.join("primes.sh").exists());
    // `run_task` destroyed the run's sandbox.
    assert_eq!(provider.alive.load(Ordering::SeqCst), 0);
    // The model was offered the five workspace tools.
    let names: Vec<_> = model.requests().unwrap()[0]
        .tools
        .iter()
        .map(|tool| tool.name.to_string())
        .collect();
    assert_eq!(
        names,
        [
            "execute_code",
            "read_file",
            "write_file",
            "list_dir",
            "search"
        ]
    );
}

#[tokio::test]
async fn the_sandbox_is_destroyed_when_the_run_fails() {
    let root = TempDir::new("failing");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(Arc::clone(&provider), &root);
    // One tool call creates the sandbox; then the script runs out and the model fails.
    let model = Scripted::new([Scripted::call(
        "execute_code",
        json!({"language": "shell", "code": "echo hi"}),
    )
    .unwrap()]);
    let agent = coder(model, &workspace).unwrap();

    let error = run_task(&agent, &workspace, "Say hi").await.unwrap_err();

    assert_eq!(error.code(), ErrorCode::Internal);
    assert_eq!(provider.alive.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_sandbox_is_destroyed_when_the_caller_stops_waiting() {
    let root = TempDir::new("dropped");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(Arc::clone(&provider), &root);
    let model = Scripted::new([
        Scripted::call(
            "execute_code",
            json!({"language": "shell", "code": "sleep 0.3"}),
        )
        .unwrap(),
        Scripted::answer("Done."),
    ]);
    let agent = coder(model, &workspace).unwrap();

    // Give up while the code is still running: the `run_task` future is dropped.
    let task = run_task(&agent, &workspace, "Wait a bit");
    let timed_out = tokio::time::timeout(Duration::from_millis(100), task).await;
    assert!(timed_out.is_err());

    // The run finishes in its own task and destroys its sandbox.
    for _ in 0..100 {
        if provider.created.load(Ordering::SeqCst) == 1
            && provider.alive.load(Ordering::SeqCst) == 0
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the sandbox of the dropped run was not destroyed");
}

#[tokio::test]
async fn the_file_tools_stay_inside_the_workspace() {
    let root = TempDir::new("escape");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(provider, &root);
    let model = Scripted::new([
        Scripted::call("read_file", json!({"path": "../../etc/passwd"})).unwrap(),
        Scripted::answer("I cannot read that file."),
    ]);
    let agent = coder(model, &workspace).unwrap();

    let output = run_task(&agent, &workspace, "Read /etc/passwd")
        .await
        .unwrap();

    let results = tool_results(&output);
    assert_eq!(results.len(), 1);
    let (result, is_error) = &results[0];
    assert!(is_error);
    let result = result.to_string();
    assert!(result.contains("outside the workspace"), "{result}");
    assert!(
        !result.contains("root:"),
        "no content of /etc/passwd came back"
    );
}

#[test]
fn the_example_workspace_creates_one_sandbox_per_run() {
    let workspace = workspace(Arc::new(LocalProvider::default())).unwrap();
    assert_eq!(workspace.lifecycle(), Lifecycle::PerRun);
}
