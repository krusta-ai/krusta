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
//! `src/main.rs` gives up after [`ANSWER_TIME_LIMIT`] (5 minutes): [`decide_from_answer`]
//! then declines the calls.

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
