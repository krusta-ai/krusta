//! Compile-time checks: the Daytona handles are `Send + Sync` and the futures of their
//! main `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_core::connector::{ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
use krusta_daytona::{DaytonaConfig, DaytonaProvider, DaytonaSandbox};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<DaytonaConfig>();
    assert_send_sync::<DaytonaProvider>();
    assert_send_sync::<DaytonaSandbox>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn daytona_futures_are_send(
    provider: &DaytonaProvider,
    sandbox: &DaytonaSandbox,
    spec: &SandboxSpec,
    request: &ExecRequest,
) {
    assert_send(&provider.create(spec));
    assert_send(&sandbox.exec(request));
    assert_send(&sandbox.read_file("/tmp/a"));
    assert_send(&sandbox.write_file("/tmp/a", b"a"));
    assert_send(&sandbox.destroy());
}
