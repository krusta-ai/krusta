//! Compile-time checks: the MCP client handles are `Send + Sync` and the futures of their
//! main `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_mcp::{McpClient, McpClientBuilder};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<McpClient>();
    assert_send_sync::<McpClientBuilder>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn mcp_futures_are_send(builder: McpClientBuilder, client: &McpClient) {
    assert_send(&builder.connect());
    assert_send(&client.refresh());
    assert_send(&client.close());
}
