//! An agent that writes and runs code in a sandbox, built with Krusta.
//!
//! [`krusta::sandbox::Workspace`] gives an agent five tools (`execute_code`, `read_file`,
//! `write_file`, `list_dir`, `search`) over any
//! [`SandboxProvider`]. `src/main.rs` uses
//! [`krusta::daytona::DaytonaProvider`], so the code the model writes runs in a Daytona
//! sandbox, never on your machine; the tests use a local stand-in.
//!
//! `execute_code` needs a person's approval: before the model's code runs, the run
//! suspends and an [`Approver`] sees the code and approves or declines it. [`run_task`]
//! asks the approver and resumes the run until it completes, then destroys the run's
//! sandbox, even when the run fails: sandboxes cost money until they are destroyed.
//!
//! The run's sandbox stays alive while the approver waits, so the terminal approver of
//! `src/main.rs` ([`AnswerLines`]) gives up after [`ANSWER_TIME_LIMIT`] (5 minutes):
//! [`decide_from_answer`] then declines the calls.

use std::sync::Arc;
use std::time::Duration;

use krusta::agent::{AgentOutput, StopReason};
use krusta::connector::SandboxProvider;
use krusta::prelude::*;
use krusta::sandbox::{Lifecycle, Workspace};
use krusta::tool::{ToolApprovalRequest, ToolApprovalResponse};

/// The agent's id.
pub const AGENT_ID: &str = "coder";

/// What the agent is told before every task.
pub const INSTRUCTIONS: &str = "You solve tasks by writing and running code. \
Write Python unless the user asks for another language. Run the code with `execute_code` \
and answer with its result; when it fails, read the error, fix the code and run it again.";

/// A workspace on `provider` with one sandbox per run ([`Lifecycle::PerRun`]), created on
/// the agent's first tool call.
///
/// Fails with `invalid_input` when the workspace settings are invalid.
pub fn workspace(provider: Arc<dyn SandboxProvider>) -> Result<Workspace> {
    Workspace::builder(provider)
        .lifecycle(Lifecycle::PerRun)
        .build()
}

/// The tool whose calls wait for a person's approval: it runs whatever the model wrote.
pub const NEEDS_APPROVAL: &str = "execute_code";

/// The coding agent, with the tools of `workspace`. Calls to [`NEEDS_APPROVAL`] suspend
/// the run until an [`Approver`] decides; the file tools run without asking.
///
/// Fails with `invalid_input` when the agent's settings are invalid (they are not, here).
pub fn coder(model: Arc<dyn ModelProvider>, workspace: &Workspace) -> Result<Agent> {
    Agent::builder(AGENT_ID)
        .description("Writes and runs code in a sandbox.")
        .model_arc(model)
        .instructions(INSTRUCTIONS)
        .tools(workspace.tools())
        .require_approval(NEEDS_APPROVAL)
        .build()
}

/// Decides on tool calls that wait for approval: a person at a terminal, a review queue,
/// a policy.
#[async_trait]
pub trait Approver: Send + Sync {
    /// The decision for every call in `request`. An error fails the run.
    async fn decide(&self, request: &ToolApprovalRequest) -> Result<ToolApprovalResponse>;
}

/// How long a person gets to answer an approval prompt: 5 minutes. Past it,
/// [`decide_from_answer`] declines the calls, so the run and its sandbox do not wait
/// forever.
pub const ANSWER_TIME_LIMIT: Duration = Duration::from_mins(5);

/// The decision for a person's `answer` to `Run it? [y/N]`: `y` (in any case, around
/// whitespace) approves every call, anything else declines them all. When `answer` does
/// not arrive within `limit`, every call is declined, with a reason that says so.
///
/// Fails with the error of `answer`.
///
/// ```
/// use std::time::Duration;
/// use krusta_example_daytona_sandbox::decide_from_answer;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> krusta::Result<()> {
/// let yes = decide_from_answer(async { Ok("y\n".to_owned()) }, Duration::from_secs(1)).await?;
/// assert!(yes.approved);
/// let silent = decide_from_answer(std::future::pending(), Duration::from_millis(10)).await?;
/// assert!(!silent.approved);
/// # Ok(())
/// # }
/// ```
pub async fn decide_from_answer(
    answer: impl Future<Output = Result<String>>,
    limit: Duration,
) -> Result<ToolApprovalResponse> {
    let Ok(answer) = tokio::time::timeout(limit, answer).await else {
        return Ok(ToolApprovalResponse::decline_all(Some(format!(
            "the user gave no answer within {limit:?}"
        ))));
    };
    Ok(if answer?.trim().eq_ignore_ascii_case("y") {
        ToolApprovalResponse::approve_all()
    } else {
        ToolApprovalResponse::decline_all(Some("the user declined to run this code".into()))
    })
}

/// Answers typed at a terminal, read line by line on a thread of their own.
///
/// The reader is a plain thread, not `spawn_blocking`: a read still waiting after the
/// time limit would keep the runtime, and so the program, from exiting.
///
/// Lines typed before a prompt answer it (`echo y | cargo run ...` approves). Only after
/// a prompt timed out are the lines already typed thrown away, so a late answer to that
/// prompt does not answer the next one. Once reading fails, the reader stops and every
/// later prompt is declined, with a reason that says the input cannot be read.
#[derive(Debug)]
pub struct AnswerLines {
    state: tokio::sync::Mutex<LinesState>,
}

/// What [`AnswerLines`] keeps between prompts.
#[derive(Debug)]
struct LinesState {
    /// Lines from the reader thread; an `Err` is its last item.
    lines: tokio::sync::mpsc::UnboundedReceiver<std::io::Result<String>>,
    /// The previous prompt got no answer within its time limit.
    timed_out: bool,
    /// Why the input can no longer be read, once the reader failed.
    failed: Option<String>,
}

impl AnswerLines {
    /// Starts reading lines from `reader` (in `src/main.rs`, stdin).
    pub fn spawn(mut reader: impl std::io::BufRead + Send + 'static) -> Self {
        let (sender, lines) = tokio::sync::mpsc::unbounded_channel();
        std::thread::spawn(move || {
            loop {
                let mut line = String::new();
                let read = reader.read_line(&mut line);
                // Stop at end of input, on an error, or once nobody listens.
                let last = !matches!(read, Ok(n) if n > 0);
                if sender.send(read.map(|_| line)).is_err() || last {
                    return;
                }
            }
        });
        Self {
            state: tokio::sync::Mutex::new(LinesState {
                lines,
                timed_out: false,
                failed: None,
            }),
        }
    }

    /// The decision for the next line, through [`decide_from_answer`] with `limit`. At end
    /// of input the calls are declined: no one is there to approve.
    ///
    /// Fails when the line cannot be read: `invalid_input` for text that is not UTF-8
    /// (the person's input), `cancelled` for any other error (no one can answer). Later
    /// prompts are then declined without waiting.
    pub async fn decide(&self, limit: Duration) -> Result<ToolApprovalResponse> {
        let mut state = self.state.lock().await;
        let state = &mut *state;
        if state.timed_out {
            // A line typed after the earlier prompt timed out does not answer this one.
            loop {
                match state.lines.try_recv() {
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => {
                        state.failed = Some(err.to_string());
                        break;
                    }
                    Err(_) => break,
                }
            }
            state.timed_out = false;
        }
        if let Some(err) = &state.failed {
            return Ok(ToolApprovalResponse::decline_all(Some(format!(
                "the answer cannot be read from the terminal ({err})"
            ))));
        }
        let (lines, failed) = (&mut state.lines, &mut state.failed);
        let mut answered = false;
        let answer = async {
            let read = lines.recv().await;
            answered = true;
            match read {
                None => Ok(String::new()),
                Some(Ok(line)) => Ok(line),
                Some(Err(err)) => {
                    *failed = Some(err.to_string());
                    let code = if err.kind() == std::io::ErrorKind::InvalidData {
                        ErrorCode::InvalidInput
                    } else {
                        ErrorCode::Cancelled
                    };
                    Err(Error::new(code, "cannot read the answer from the terminal")
                        .with_source(err))
                }
            }
        };
        let decision = decide_from_answer(answer, limit).await;
        state.timed_out = !answered;
        decision
    }
}

/// Runs `task`, asks `approver` whenever the run suspends for approval and resumes it,
/// and destroys the run's sandbox afterwards.
///
/// The run and the cleanup happen in a spawned task, so dropping this future (a timeout,
/// a cancelled request) does not skip the cleanup: the run goes on to the end and its
/// sandbox is destroyed. A process that exits mid-run still leaves the sandbox behind
/// until the provider's own expiry (by default Daytona stops a sandbox after 15 idle
/// minutes and then deletes it); call [`Workspace::shutdown`] before exiting.
///
/// The cleanup also waits for the approver: a sandbox created earlier in the run (by
/// `write_file`, say) stays alive while [`Approver::decide`] waits, so an approver that
/// asks a person should give up after a time limit of its own.
///
/// Fails with the run's or the approver's error, or else with the error of destroying the
/// sandbox: a cleanup error never hides the run's. Fails with `internal` if the task
/// panicked.
///
/// A model that keeps asking for declined calls cannot loop forever: model calls before
/// and after each resume count toward the agent's `max_steps` (10 by default), and the
/// run then stops with [`StopReason::MaxSteps`].
pub async fn run_task(
    agent: &Agent,
    workspace: &Workspace,
    approver: Arc<dyn Approver>,
    task: &str,
) -> Result<AgentOutput> {
    let (agent, workspace, task) = (agent.clone(), workspace.clone(), task.to_owned());
    let run = tokio::spawn(async move {
        let run = RunId::generate();
        let output = run_with_approvals(&agent, approver.as_ref(), &run, task).await;
        if output.is_err() {
            // A run that failed while suspended would otherwise wait for its expiry.
            agent.discard_suspended(&run);
        }
        let destroyed = workspace.destroy_run(&run).await;
        let output = output?;
        destroyed?;
        Ok(output)
    });
    run.await
        .map_err(|err| Error::internal("the task's run panicked").with_source(err))?
}

/// Runs `task` as run `run`, and resumes it after each approval round until it stops for
/// another reason.
async fn run_with_approvals(
    agent: &Agent,
    approver: &dyn Approver,
    run: &RunId,
    task: String,
) -> Result<AgentOutput> {
    let options = GenerateOptions::default().with_run_id(run.clone());
    let mut output = agent.generate(task, options).await?;
    while output.stop == StopReason::Suspended {
        let request = output
            .approval
            .as_ref()
            .ok_or_else(|| Error::internal("a suspended run lists no calls to approve"))?;
        let response = approver.decide(request).await?;
        output = agent.resume(run, response).await?;
    }
    Ok(output)
}
