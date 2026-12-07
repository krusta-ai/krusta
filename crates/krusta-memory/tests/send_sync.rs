//! Compile-time checks: `Memory` is `Send + Sync` and the futures of its main `async fn`s
//! are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_core::id::{ResourceId, TenantId, ThreadId};
use krusta_memory::Memory;

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Memory>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn memory_futures_are_send(
    memory: &Memory,
    tenant: &TenantId,
    thread: &ThreadId,
    resource: &ResourceId,
) {
    assert_send(&memory.recall(tenant, thread, resource));
    assert_send(&memory.save(tenant, thread, resource, &[]));
}
