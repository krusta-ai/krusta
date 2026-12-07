//! Compile-time checks: the server handles are `Send + Sync` and the futures of their main
//! `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use std::sync::Arc;

use krusta_core::api::CreateRunRequest;
use krusta_core::connector::Store;
use krusta_core::id::ThreadId;
use krusta_core::id::{RunId, TenantId};
use krusta_core::principal::Caller;
use krusta_core::runner::{AgentRunner, RequestContext};
use krusta_server::{
    MemoryTraces, RunManager, Scoped, Server, ServerBuilder, ServerState, SimpleAuth,
    StoredRunGuard,
};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    const fn assert_send_type<T: Send>() {}
    assert_send_sync::<Server>();
    assert_send_sync::<ServerState>();
    assert_send_sync::<RunManager>();
    assert_send_sync::<StoredRunGuard>();
    assert_send_sync::<MemoryTraces>();
    assert_send_sync::<SimpleAuth>();
    assert_send_sync::<Scoped<'static, dyn Store>>();
    // A builder is moved, not shared: `Send` is enough (custom routes are `FnOnce + Send`).
    assert_send_type::<ServerBuilder>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn server_futures_are_send(server: Server) {
    assert_send(&server.recover_lapsed_runs());
    assert_send(&server.serve("127.0.0.1:0"));
}

#[expect(dead_code, reason = "compile-time check only")]
fn stored_run_futures_are_send(
    runs: &Arc<RunManager>,
    agent: Arc<dyn AgentRunner>,
    request: CreateRunRequest,
    caller: RequestContext,
    run_id: &RunId,
    guard: StoredRunGuard,
) {
    assert_send(&runs.store_pending(&agent, request, caller));
    assert_send(&runs.start_stored(agent, &TenantId::local(), run_id));
    assert_send(&guard.wait());
}

#[expect(dead_code, reason = "compile-time check only")]
fn run_manager_futures_are_send(
    runs: &Arc<RunManager>,
    agent: Arc<dyn AgentRunner>,
    request: CreateRunRequest,
    caller: &RequestContext,
    run_id: &RunId,
) {
    assert_send(&runs.start(agent, request, caller.clone()));
    assert_send(&runs.resume(run_id, serde_json::Value::Null, caller.clone()));
    assert_send(&runs.cancel(run_id, caller));
    assert_send(&runs.wait(run_id, caller));
    assert_send(&runs.subscribe(run_id, None, caller));
}

#[expect(dead_code, reason = "compile-time check only")]
fn scoped_futures_are_send(state: &ServerState, caller: &Caller, thread: &ThreadId) {
    let store = state.scoped(caller);
    assert_send(&store.get_thread(thread));
}
