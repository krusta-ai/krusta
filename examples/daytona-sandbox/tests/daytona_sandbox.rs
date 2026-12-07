//! Runs the coding agent with a scripted model and a local stand-in for Daytona: the
//! workspace tools run real processes in a temporary directory. No API key, no network.
//!
//! The stand-in isolates nothing; it is only for tests whose code is written here.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::io::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use krusta::connector::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta::id::SandboxId;
use krusta::prelude::*;
use krusta::sandbox::{Lifecycle, Workspace};
use krusta::serde_json::{Value, json};
use krusta::tool::{ToolApprovalRequest, ToolApprovalResponse};
use krusta_example_common::{Scripted, tool_results};
use krusta_example_daytona_sandbox::{
    AnswerLines, Approver, coder, decide_from_answer, run_task, workspace,
};

/// Creates [`Local`] sandboxes and counts how many were created and are alive. It follows
/// the `Sandbox` contract (checked by `local_stand_in_follows_the_sandbox_contract`), so
/// the tools behave here as they do on a real provider.
#[derive(Default)]
struct LocalProvider {
    created: AtomicUsize,
    alive: Arc<AtomicUsize>,
}

#[async_trait]
impl SandboxProvider for LocalProvider {
    async fn create(&self, spec: &SandboxSpec) -> Result<Box<dyn Sandbox>> {
        self.created.fetch_add(1, Ordering::SeqCst);
        self.alive.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Local {
            id: SandboxId::try_from("local")?,
            spec: spec.clone(),
            alive: Arc::clone(&self.alive),
            destroyed: AtomicBool::new(false),
        }))
    }
}

struct Local {
    id: SandboxId,
    spec: SandboxSpec,
    alive: Arc<AtomicUsize>,
    destroyed: AtomicBool,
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
        command.args(args).envs(&self.spec.env).kill_on_drop(true);
        if let Some(cwd) = &request.cwd {
            command.current_dir(cwd);
        }
        let run = command.output();
        let out = match request.timeout {
            None => run.await,
            Some(timeout) => match tokio::time::timeout(timeout, run).await {
                Ok(out) => out,
                // Dropping `run` kills the command (`kill_on_drop`).
                Err(_) => {
                    return Ok(ExecOutput {
                        exit_code: None,
                        stdout: String::new(),
                        stderr: String::new(),
                    });
                }
            },
        }
        .map_err(Error::backend)?;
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
        let shown = path.clone();
        tokio::task::spawn_blocking(move || std::fs::read(path))
            .await
            .map_err(Error::backend)?
            .map_err(|err| match err.kind() {
                std::io::ErrorKind::NotFound => Error::not_found("file", shown).with_source(err),
                _ => Error::backend(err),
            })
    }

    async fn destroy(&self) -> Result<()> {
        // Idempotent: only the first call counts.
        if !self.destroyed.swap(true, Ordering::SeqCst) {
            self.alive.fetch_sub(1, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Gives the same decision every time and records what it was asked.
struct Fixed {
    response: ToolApprovalResponse,
    asked: Mutex<Vec<ToolApprovalRequest>>,
}

impl Fixed {
    fn new(response: ToolApprovalResponse) -> Arc<Self> {
        Arc::new(Self {
            response,
            asked: Mutex::new(Vec::new()),
        })
    }

    fn asked(&self) -> Vec<ToolApprovalRequest> {
        self.asked.lock().unwrap().clone()
    }
}

#[async_trait]
impl Approver for Fixed {
    async fn decide(&self, request: &ToolApprovalRequest) -> Result<ToolApprovalResponse> {
        self.asked.lock().unwrap().push(request.clone());
        Ok(self.response.clone())
    }
}

fn approve() -> Arc<Fixed> {
    Fixed::new(ToolApprovalResponse::approve_all())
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

    let output = run_task(&agent, &workspace, approve(), "Sum the primes below 10")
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

    let error = run_task(&agent, &workspace, approve(), "Say hi")
        .await
        .unwrap_err();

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
    let task = run_task(&agent, &workspace, approve(), "Wait a bit");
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

    let output = run_task(&agent, &workspace, approve(), "Read /etc/passwd")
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

#[tokio::test]
async fn code_runs_only_after_approval() {
    let root = TempDir::new("approved");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(Arc::clone(&provider), &root);
    let code = "echo ran > ran.txt";
    let model = Scripted::new([
        Scripted::call("execute_code", json!({"language": "shell", "code": code})).unwrap(),
        Scripted::answer("Done."),
    ]);
    let agent = coder(model, &workspace).unwrap();
    let approver = approve();

    let output = run_task(&agent, &workspace, approver.clone(), "Write a file")
        .await
        .unwrap();

    assert_eq!(output.text, "Done.");
    // The approver saw exactly the code that ran.
    let asked = approver.asked();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].calls[0].name.as_str(), "execute_code");
    assert_eq!(asked[0].calls[0].arguments["code"], code);
    assert!(root.0.join("ran.txt").exists());
    assert_eq!(provider.alive.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn declined_code_does_not_run_and_the_model_is_told() {
    let root = TempDir::new("declined");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(Arc::clone(&provider), &root);
    let model = Scripted::new([
        Scripted::call(
            "execute_code",
            json!({"language": "shell", "code": "echo ran > ran.txt"}),
        )
        .unwrap(),
        Scripted::answer("I did not run it."),
    ]);
    let agent = coder(model.clone(), &workspace).unwrap();
    let approver = Fixed::new(ToolApprovalResponse::decline_all(Some(
        "not today".to_owned(),
    )));

    let output = run_task(&agent, &workspace, approver, "Write a file")
        .await
        .unwrap();

    assert_eq!(output.text, "I did not run it.");
    assert!(!root.0.join("ran.txt").exists(), "declined code never ran");
    let results = tool_results(&output);
    assert_eq!(results.len(), 1);
    assert!(results[0].1);
    assert!(
        results[0].0.to_string().contains("not today"),
        "{:?}",
        results[0]
    );
    // Nothing ran, so no sandbox was created.
    assert_eq!(provider.created.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_file_tools_need_no_approval() {
    let root = TempDir::new("files");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(provider, &root);
    let model = Scripted::new([
        Scripted::call("write_file", json!({"path": "a.txt", "content": "a"})).unwrap(),
        Scripted::answer("Written."),
    ]);
    let agent = coder(model, &workspace).unwrap();
    let approver = approve();

    run_task(&agent, &workspace, approver.clone(), "Write a.txt")
        .await
        .unwrap();

    assert_eq!(approver.asked(), []);
}

#[tokio::test]
async fn a_model_that_keeps_asking_stops_at_max_steps() {
    let root = TempDir::new("rounds");
    let provider = Arc::new(LocalProvider::default());
    let workspace = local_workspace(provider, &root);
    let ask =
        || Scripted::call("execute_code", json!({"language": "shell", "code": "true"})).unwrap();
    let model = Scripted::new((0..20).map(|_| ask()));
    let agent = coder(model, &workspace).unwrap();
    let approver = Fixed::new(ToolApprovalResponse::decline_all(None));

    let output = run_task(&agent, &workspace, approver.clone(), "Loop")
        .await
        .unwrap();

    // Model calls before and after each resume count toward `max_steps` (10).
    assert_eq!(output.stop, krusta::agent::StopReason::MaxSteps);
    assert_eq!(approver.asked().len(), 10);
}

#[test]
fn the_example_workspace_creates_one_sandbox_per_run() {
    let workspace = workspace(Arc::new(LocalProvider::default())).unwrap();
    assert_eq!(workspace.lifecycle(), Lifecycle::PerRun);
}

#[tokio::test]
async fn an_unanswered_prompt_declines_the_calls_after_the_time_limit() {
    let limit = Duration::from_millis(50);
    let silent = tokio::time::timeout(
        Duration::from_secs(5),
        decide_from_answer(std::future::pending(), limit),
    )
    .await
    .expect("the approver waited past its time limit")
    .unwrap();
    assert!(!silent.approved);
    assert!(silent.reason.unwrap().contains("no answer"));

    let yes = decide_from_answer(async { Ok(" Y\n".to_owned()) }, limit).await;
    assert!(yes.unwrap().approved);
    let no = decide_from_answer(async { Ok("n\n".to_owned()) }, limit).await;
    assert!(!no.unwrap().approved);
    let failed = decide_from_answer(async { Err(Error::cancelled("stdin closed")) }, limit).await;
    assert_eq!(failed.unwrap_err().code(), ErrorCode::Cancelled);
}

#[tokio::test]
async fn a_line_typed_before_the_prompt_answers_it() {
    let answers = AnswerLines::spawn(std::io::Cursor::new("y\n"));
    // Let the reader take the line before the prompt.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let yes = answers.decide(Duration::from_secs(5)).await.unwrap();
    assert!(yes.approved);
    // End of input: no one is left to approve.
    let eof = answers.decide(Duration::from_secs(5)).await.unwrap();
    assert!(!eof.approved);
}

#[tokio::test]
async fn a_late_answer_does_not_answer_the_next_prompt() {
    let (reader, mut writer) = std::io::pipe().unwrap();
    let answers = AnswerLines::spawn(std::io::BufReader::new(reader));
    let silent = answers.decide(Duration::from_millis(50)).await.unwrap();
    assert!(!silent.approved);

    // The answer to the prompt that timed out arrives before the next prompt.
    writeln!(writer, "y").unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let next = answers.decide(Duration::from_millis(200)).await.unwrap();
    assert!(!next.approved, "the late `y` answered the next prompt");
    assert!(next.reason.unwrap().contains("no answer"));

    // An answer typed while a prompt waits still counts.
    let typing = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        writeln!(writer, "y").unwrap();
        writer
    });
    let yes = answers.decide(Duration::from_secs(5)).await.unwrap();
    assert!(yes.approved);
    drop(typing.join().unwrap());
}

#[tokio::test]
async fn prompts_after_a_read_error_are_declined() {
    let answers = AnswerLines::spawn(std::io::Cursor::new(vec![0xff, b'\n', b'y', b'\n']));
    let err = answers.decide(Duration::from_secs(5)).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let next = answers.decide(Duration::from_secs(5)).await.unwrap();
    assert!(!next.approved);
    assert!(next.reason.unwrap().contains("cannot be read"));
}

#[tokio::test]
async fn local_stand_in_follows_the_sandbox_contract() {
    krusta_testkit::sandbox::run_all(&LocalProvider::default()).await;
}
