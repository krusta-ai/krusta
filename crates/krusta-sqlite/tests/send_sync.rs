//! Compile-time checks: `SqliteStore` is `Send + Sync` and the future of `open` is `Send`
//! (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_sqlite::SqliteStore;

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<SqliteStore>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn sqlite_futures_are_send() {
    assert_send(&SqliteStore::open("krusta.db"));
}
