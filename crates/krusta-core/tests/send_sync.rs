//! Compile-time checks: shared handles of `krusta-core` are `Send + Sync` (AGENTS.md rules
//! 12 and 35). This file only has to compile.

use krusta_core::cancel::{CancelOnDrop, CancellationToken, Cancelled};
use krusta_core::connector::TraceStore;
use krusta_core::observe::{AggregateQuery, RetentionPolicy, SpanFilter, TraceFilter};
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
    assert_send_sync::<SpanFilter>();
    assert_send_sync::<TraceFilter>();
    assert_send_sync::<AggregateQuery>();
    assert_send_sync::<RetentionPolicy>();
    assert_send_sync::<std::sync::Arc<dyn TraceStore>>();
};

#[cfg(feature = "memory")]
const _: () = {
    use krusta_core::memory::{
        MemoryBlobStore, MemoryCache, MemoryQueue, MemoryStore, MemoryTraceStore, MemoryVectorStore,
    };
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemoryStore>();
    assert_send_sync::<MemoryCache>();
    assert_send_sync::<MemoryVectorStore>();
    assert_send_sync::<MemoryBlobStore>();
    assert_send_sync::<MemoryQueue>();
    assert_send_sync::<MemoryTraceStore>();
    assert_send_sync::<krusta_core::connector::StoreExporter<MemoryTraceStore>>();
    assert_send_sync::<krusta_core::connector::StoreExporter<dyn krusta_core::connector::TraceStore>>(
    );
};
