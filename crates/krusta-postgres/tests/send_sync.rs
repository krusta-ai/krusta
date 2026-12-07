//! Compile-time checks: the Postgres handles are `Send + Sync` and the futures of their
//! inherent `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to
//! compile.

use krusta_postgres::{PostgresQueue, PostgresStore, PostgresVectorStore, connect_pool};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<PostgresStore>();
    assert_send_sync::<PostgresVectorStore>();
    assert_send_sync::<PostgresQueue>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn postgres_futures_are_send(
    store: &PostgresStore,
    vectors: &PostgresVectorStore,
    queue: &PostgresQueue,
) {
    assert_send(&connect_pool("postgres://localhost"));
    assert_send(&PostgresStore::connect("postgres://localhost"));
    assert_send(&store.migrate());
    assert_send(&PostgresVectorStore::connect("postgres://localhost"));
    assert_send(&vectors.migrate());
    assert_send(&PostgresQueue::connect("postgres://localhost"));
    assert_send(&queue.migrate());
}
