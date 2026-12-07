//! Compile-time checks: the future of `run_task` is `Send` (AGENTS.md rule 35), so it can
//! be spawned. This file only has to compile.

use std::sync::Arc;

use krusta::prelude::*;
use krusta::sandbox::Workspace;
use krusta_example_daytona_sandbox::{Approver, run_task};

#[expect(dead_code, reason = "compile-time check only")]
fn run_task_is_send(agent: &Agent, workspace: &Workspace, approver: Arc<dyn Approver>) {
    fn assert_send<T: Send>(_: &T) {}
    assert_send(&run_task(agent, workspace, approver, "task"));
}
