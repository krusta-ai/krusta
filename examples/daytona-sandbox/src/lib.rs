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
/// Fails with the run's error, or else with the error of destroying the sandbox: a
/// cleanup error never hides the run's.
pub async fn run_task(agent: &Agent, workspace: &Workspace, task: &str) -> Result<AgentOutput> {
    let run = RunId::generate();
    let options = GenerateOptions::default().with_run_id(run.clone());
    let output = agent.generate(task, options).await;
    let destroyed = workspace.destroy_run(&run).await;
    let output = output?;
    destroyed?;
    Ok(output)
}
