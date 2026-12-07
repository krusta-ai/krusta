//! Compile-time checks: the Cloudflare handles are `Send + Sync` and the futures of their
//! inherent `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to
//! compile.

use krusta_cloudflare::{
    CloudflareClient, D1Store, MetadataIndexType, R2BlobStore, VectorizeStore,
};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<CloudflareClient>();
    assert_send_sync::<D1Store>();
    assert_send_sync::<R2BlobStore>();
    assert_send_sync::<VectorizeStore>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn store_futures_are_send(d1: &D1Store, r2: &R2BlobStore, vectorize: &VectorizeStore) {
    assert_send(&d1.migrate());
    assert_send(&r2.ensure_bucket());
    let tenant = krusta_core::id::TenantId::local();
    assert_send(&vectorize.create_metadata_index(
        &tenant,
        "index",
        "property",
        MetadataIndexType::String,
    ));
}
