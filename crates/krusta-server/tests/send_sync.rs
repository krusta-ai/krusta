//! Compile-time checks: the server handles are `Send + Sync` and the futures of their main
//! `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_server::{RunManager, Server, ServerBuilder, ServerState};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    const fn assert_send_type<T: Send>() {}
    assert_send_sync::<Server>();
    assert_send_sync::<ServerState>();
    assert_send_sync::<RunManager>();
    // A builder is moved, not shared: `Send` is enough (custom routes are `FnOnce + Send`).
    assert_send_type::<ServerBuilder>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn server_futures_are_send(server: Server) {
    assert_send(&server.serve("127.0.0.1:0"));
}
