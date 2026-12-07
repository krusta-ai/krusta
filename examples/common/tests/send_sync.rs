//! Compile-time checks: the models the examples share across tasks are `Send + Sync`
//! (AGENTS.md rule 35). This file only has to compile.

use krusta_example_common::{Echo, Scripted};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Scripted>();
    assert_send_sync::<Echo>();
};
