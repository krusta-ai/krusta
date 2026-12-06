//! Compile-time checks: the agent handles are `Send + Sync` and the futures of their main
//! `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_agent::{
    Agent, AgentBuilder, AgentStream, GenerateOptions, StructuredStream, StructuringModel,
};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Agent>();
    assert_send_sync::<AgentBuilder>();
    assert_send_sync::<AgentStream>();
    assert_send_sync::<GenerateOptions>();
    assert_send_sync::<StructuringModel>();
    // `T` only needs `Send`: the run's result waits behind a never-locked `Mutex`.
    assert_send_sync::<StructuredStream<std::cell::Cell<u8>>>();
};

const _: () = {
    const fn assert_unpin_static<T: Unpin + 'static>() {}
    assert_unpin_static::<StructuredStream<std::marker::PhantomPinned>>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn agent_futures_are_send(agent: &Agent) {
    assert_send(&agent.generate("hi", GenerateOptions::default()));
    assert_send(&agent.generate_as::<serde_json::Value>("hi", GenerateOptions::default()));
    let run_id = krusta_core::id::RunId::generate();
    assert_send(&agent.resume(
        &run_id,
        krusta_core::tool::ToolApprovalResponse::approve_all(),
    ));
}
