//! Compile-time checks: the workspace handles are `Send + Sync` and the futures of
//! `Workspace`'s `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to
//! compile.

use krusta_core::id::{RunId, ThreadId};
use krusta_sandbox::{Workspace, WorkspaceBuilder};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Workspace>();
    assert_send_sync::<WorkspaceBuilder>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn workspace_futures_are_send(workspace: &Workspace, thread: &ThreadId, run: &RunId) {
    assert_send(&workspace.destroy_thread(thread));
    assert_send(&workspace.destroy_run(run));
    assert_send(&workspace.shutdown());
}
