//! An agent that writes and runs code in a sandbox, built with Krusta.
//!
//! [`krusta::sandbox::Workspace`] gives an agent five tools (`execute_code`, `read_file`,
//! `write_file`, `list_dir`, `search`) over any
//! [`SandboxProvider`]. `src/main.rs` uses
//! [`krusta::daytona::DaytonaProvider`], so the code the model writes runs in a Daytona
//! sandbox, never on your machine; the tests use a local stand-in.
//!
//! [`run_task`] runs one task and then destroys the run's sandbox, even when the run
//! fails: sandboxes cost money until they are destroyed.

use std::sync::Arc;

use krusta::agent::AgentOutput;
use krusta::connector::SandboxProvider;
use krusta::prelude::*;
use krusta::sandbox::{Lifecycle, Workspace};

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

/// The coding agent, with the tools of `workspace`.
///
/// Fails with `invalid_input` when the agent's settings are invalid (they are not, here).
pub fn coder(model: Arc<dyn ModelProvider>, workspace: &Workspace) -> Result<Agent> {
    Agent::builder(AGENT_ID)
        .description("Writes and runs code in a sandbox.")
        .model_arc(model)
        .instructions(INSTRUCTIONS)
        .tools(workspace.tools())
        .build()
}

/// Runs `task` and destroys the run's sandbox afterwards.
///
/// The run and the cleanup happen in a spawned task, so dropping this future (a timeout,
/// a cancelled request) does not skip the cleanup: the run goes on to the end and its
/// sandbox is destroyed. A process that exits mid-run still leaves the sandbox behind
/// until the provider's own expiry (by default Daytona stops a sandbox after 15 idle
/// minutes and then deletes it); call [`Workspace::shutdown`] before exiting.
///
/// Fails with the run's error, or else with the error of destroying the sandbox: a
/// cleanup error never hides the run's. Fails with `internal` if the task panicked.
pub async fn run_task(agent: &Agent, workspace: &Workspace, task: &str) -> Result<AgentOutput> {
    let (agent, workspace, task) = (agent.clone(), workspace.clone(), task.to_owned());
    let run = tokio::spawn(async move {
        let run = RunId::generate();
        let options = GenerateOptions::default().with_run_id(run.clone());
        let output = agent.generate(task, options).await;
        let destroyed = workspace.destroy_run(&run).await;
        let output = output?;
        destroyed?;
        Ok(output)
    });
    run.await
        .map_err(|err| Error::internal("the task's run panicked").with_source(err))?
}
