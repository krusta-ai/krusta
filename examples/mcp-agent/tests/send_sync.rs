//! Compile-time checks: the example's shared handles are `Send + Sync` and the future of
//! `start_notes_server` is `Send` (AGENTS.md rule 35). This file only has to compile.

use krusta_example_mcp_agent::{NotesServer, RunningNotesServer, start_notes_server};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<NotesServer>();
    assert_send_sync::<RunningNotesServer>();
};

#[expect(dead_code, reason = "compile-time check only")]
fn start_notes_server_is_send(notes: NotesServer) {
    fn assert_send<T: Send>(_: &T) {}
    assert_send(&start_notes_server(notes));
}
