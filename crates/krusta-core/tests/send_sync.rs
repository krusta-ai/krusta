//! Compile-time checks: shared handles of `krusta-core` are `Send + Sync` (AGENTS.md rules
//! 12 and 35). This file only has to compile.

use krusta_core::cancel::{CancelOnDrop, CancellationToken, Cancelled};
use krusta_core::runner::{Extensions, RequestContext};
use krusta_core::tool::ToolContext;

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<CancellationToken>();
    assert_send_sync::<Cancelled>();
    assert_send_sync::<CancelOnDrop>();
    assert_send_sync::<Extensions>();
    assert_send_sync::<RequestContext>();
    assert_send_sync::<ToolContext>();
};

#[cfg(feature = "memory")]
const _: () = {
    use krusta_core::memory::{
        MemoryBlobStore, MemoryCache, MemoryQueue, MemoryStore, MemoryVectorStore,
    };
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemoryStore>();
    assert_send_sync::<MemoryCache>();
    assert_send_sync::<MemoryVectorStore>();
    assert_send_sync::<MemoryBlobStore>();
    assert_send_sync::<MemoryQueue>();
};
