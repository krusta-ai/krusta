//! Message history memory for [Krusta](https://krusta.ai) agents.
//!
//! [`Memory`] keeps a conversation going across runs: before a run it *recalls* the last
//! messages of a thread, so the model sees what was said before, and after the run it
//! *saves* the new messages (the user message, then the assistant and tool messages, in
//! order). Messages live in any [`ThreadStore`] backend (memory, Postgres, Redis, D1, ...).
//!
//! # Example
//!
//! ```
//! use std::sync::Arc;
//!
//! use krusta_core::id::{ResourceId, ThreadId};
//! use krusta_core::memory::MemoryStore;
//! use krusta_core::message::Message;
//! use krusta_memory::Memory;
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> krusta_core::Result<()> {
//!     let memory = Memory::new(Arc::new(MemoryStore::new())).last_messages(10);
//!     // An unguessable id: see "Thread ids" below.
//!     let thread = ThreadId::generate();
//!     let user = ResourceId::try_from("user_1")?;
//!
//!     // First run: nothing to recall yet (the thread does not exist until `save`).
//!     assert!(memory.recall(&thread, &user).await?.is_empty());
//!     memory
//!         .save(&thread, &user, &[Message::user("My name is Ana."), Message::assistant("Hi Ana!")])
//!         .await?;
//!
//!     // Second run: the first exchange is back in the context.
//!     let history = memory.recall(&thread, &user).await?;
//!     assert_eq!(history.len(), 2);
//!     assert_eq!(history[0].text(), "My name is Ana.");
//!     Ok(())
//! }
//! ```
//!
//! # Resource isolation
//!
//! Every call names the thread *and* the resource (user, tenant) it acts for. A thread owned
//! by another resource is never read or written: the call fails with
//! [`ErrorCode::NotFound`].
//!
//! # Thread ids
//!
//! [`save`](Memory::save) creates a missing thread, owned by the calling resource, and
//! [`recall`](Memory::recall) of a missing thread returns an empty history. So a caller
//! *can* tell another resource's thread (`not_found`) from a missing one (empty history,
//! or a successful `save`), and the first resource to save under an id owns it. With
//! caller-chosen ids this is an existence oracle and allows id squatting: someone who
//! guesses a future id can claim it first. Thread ids must therefore be unguessable (for
//! example [`ThreadId::generate`]) or scoped per resource (for example derived from the
//! resource id), never taken unchecked from end-user input.
//!
//! # System messages
//!
//! Agent instructions are not history: the agent runtime sends them on every run and does
//! not save them. A system message that the application does save is stored and recalled
//! like any other message, in its position, and counts towards the window.
//!
//! # Open questions
//!
//! - [`save`](Memory::save) checks the owner, then appends. The store's append is not
//!   scoped to a resource, so if the thread is deleted and recreated by another resource
//!   between the check and the append, the messages land in the new owner's thread. Closing
//!   this needs an owner-scoped append in [`ThreadStore`] (an RFC change).

use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;

use krusta_core::connector::{Thread, ThreadStore};
use krusta_core::id::{ResourceId, ThreadId};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::page::{MAX_PAGE_SIZE, PageRequest};
use krusta_core::{Error, ErrorCode, Result};

/// How many messages [`Memory::recall`] returns unless set with [`Memory::last_messages`].
pub const DEFAULT_LAST_MESSAGES: usize = 20;

/// Message history of threads, backed by a [`ThreadStore`].
///
/// Cheap to clone (the store is shared through an [`Arc`]) and `Send + Sync`, so one
/// `Memory` can serve every run of an agent.
///
/// `Memory::new` takes an `Arc<dyn ThreadStore>`; an `Arc<dyn Store>` or an
/// `Arc<MemoryStore>` converts to it implicitly.
#[derive(Clone)]
pub struct Memory {
    store: Arc<dyn ThreadStore>,
    last_messages: usize,
}

// `Memory` is shared across tasks by agent runtimes: keep it `Clone + Send + Sync`.
const _: fn() = || {
    fn assert_shareable<T: Clone + Send + Sync>() {}
    assert_shareable::<Memory>();
};

impl fmt::Debug for Memory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Memory")
            .field("last_messages", &self.last_messages)
            .finish_non_exhaustive()
    }
}

impl Memory {
    /// History over `store`, recalling the last [`DEFAULT_LAST_MESSAGES`] messages.
    pub fn new(store: Arc<dyn ThreadStore>) -> Self {
        Self {
            store,
            last_messages: DEFAULT_LAST_MESSAGES,
        }
    }

    /// Sets how many of the latest messages [`recall`](Self::recall) returns, at most.
    ///
    /// `0` turns recall off: it still checks the thread's owner, then returns nothing.
    #[must_use]
    pub fn last_messages(mut self, n: usize) -> Self {
        self.last_messages = n;
        self
    }

    /// The configured maximum number of recalled messages (see
    /// [`last_messages`](Self::last_messages)).
    pub fn last_messages_limit(&self) -> usize {
        self.last_messages
    }

    /// Loads the thread's recent history, oldest first, to put before the new user message.
    ///
    /// Never writes: a thread that does not exist yields an empty history (only
    /// [`save`](Self::save) creates threads; see the crate docs on thread ids).
    ///
    /// Returns at most [`last_messages_limit`](Self::last_messages_limit) messages, trimmed
    /// so the model gets a valid conversation, so the result can be shorter than the limit:
    ///
    /// 1. Leading tool results whose tool call fell outside the window are dropped
    ///    (`Role::Tool` messages and messages holding a [`ContentPart::ToolResult`]).
    /// 2. Leading messages before the first [`Role::User`] message are dropped. If the
    ///    window holds no user message, it is kept as step 1 left it.
    /// 3. A trailing assistant message whose tool calls are not all answered by a later
    ///    [`ContentPart::ToolResult`] is dropped, with anything after it (a run that
    ///    stopped mid tool call).
    ///
    /// After reading the messages, the thread is read again; if it was deleted, recreated
    /// or changed owner meanwhile, the call fails with `not_found` rather than return
    /// messages of a thread the caller may not own.
    ///
    /// # Cost
    ///
    /// [`ThreadStore::list_messages`] only pages oldest first, so `recall` reads every
    /// message of the thread to keep the last ones: time and store reads are O(total
    /// messages in the thread), memory is O(limit). This is a known limitation, to be
    /// lifted by an additive store method that reads the newest messages first.
    ///
    /// # Errors
    ///
    /// - [`ErrorCode::NotFound`] if the thread belongs to another resource (nothing is
    ///   read), or was replaced while being read.
    /// - [`ErrorCode::Backend`] if the store's pagination does not advance (a page returns
    ///   the cursor it was given, or is empty but has a next cursor).
    /// - Any error of the store.
    pub async fn recall(&self, thread: &ThreadId, resource: &ResourceId) -> Result<Vec<Message>> {
        let Some(before) = self.store.get_thread(thread).await? else {
            return Ok(Vec::new());
        };
        check_owner(&before, resource)?;
        if self.last_messages == 0 {
            return Ok(Vec::new());
        }
        let mut window = self.last_window(thread).await?;
        match self.store.get_thread(thread).await? {
            Some(after)
                if after.resource_id == before.resource_id
                    && after.created_at == before.created_at => {}
            _ => return Err(Error::not_found("thread", thread)),
        }
        trim_window(&mut window);
        Ok(window.into())
    }

    /// Appends `messages` to the thread, in the order given, creating the thread (owned by
    /// `resource`) if it does not exist.
    ///
    /// The append is atomic: all messages are stored or none. An empty slice only ensures
    /// the thread exists.
    ///
    /// Not idempotent: every call appends. If a call fails in a way that leaves it unclear
    /// whether the append happened (a timeout, a lost connection), retrying it can store the
    /// messages twice; check the history before retrying when duplicates matter.
    ///
    /// The owner check and the append are two store calls; see the crate's open questions
    /// for the race between them.
    ///
    /// # Errors
    ///
    /// - [`ErrorCode::InvalidInput`] if a message holds a [`ContentPart::Unknown`] part,
    ///   which must never be stored. Nothing is changed.
    /// - [`ErrorCode::NotFound`] if the thread belongs to another resource. Nothing is
    ///   written.
    /// - Any error of the store.
    pub async fn save(
        &self,
        thread: &ThreadId,
        resource: &ResourceId,
        messages: &[Message],
    ) -> Result<()> {
        if let Some(message) = messages
            .iter()
            .find(|m| m.content.iter().any(|p| matches!(p, ContentPart::Unknown)))
        {
            return Err(Error::invalid_input(format!(
                "message `{}` has a content part of unknown type; it cannot be stored",
                message.id
            )));
        }
        self.ensure_thread(thread, resource).await?;
        if messages.is_empty() {
            return Ok(());
        }
        self.store.append_messages(thread, messages).await
    }

    /// Makes sure `id` exists and belongs to `resource`, creating it if missing.
    ///
    /// A thread owned by another resource yields `not_found` rather than `unauthorized`,
    /// so the caller is not told who owns it. This does not hide that the id is taken:
    /// see the crate docs on thread ids.
    ///
    /// Two first calls can race to create the thread; the loser gets `conflict` from
    /// `create_thread`, reads the winner's thread and checks its owner like any other.
    async fn ensure_thread(&self, id: &ThreadId, resource: &ResourceId) -> Result<()> {
        if let Some(existing) = self.store.get_thread(id).await? {
            return check_owner(&existing, resource);
        }
        let mut created = Thread::new(resource.clone());
        created.id = id.clone();
        match self.store.create_thread(&created).await {
            Ok(()) => Ok(()),
            Err(err) if err.code() == ErrorCode::Conflict => {
                let winner = self.store.get_thread(id).await?.ok_or_else(|| {
                    Error::conflict(format!(
                        "thread `{id}` was created and deleted concurrently"
                    ))
                })?;
                check_owner(&winner, resource)
            }
            Err(err) => Err(err),
        }
    }

    /// The last `last_messages` messages of the thread, oldest first.
    ///
    /// Walks every page and keeps a bounded queue: memory is O(window), time is
    /// O(messages in the thread). Fails with `backend` if the store's cursor does not
    /// advance, instead of looping forever.
    async fn last_window(&self, thread: &ThreadId) -> Result<VecDeque<Message>> {
        let n = self.last_messages;
        let mut window = VecDeque::with_capacity(n.min(MAX_PAGE_SIZE as usize));
        let mut page = PageRequest::first(MAX_PAGE_SIZE);
        loop {
            let result = self.store.list_messages(thread, &page).await?;
            if let Some(next) = &result.next_cursor
                && (result.items.is_empty() || page.cursor.as_ref() == Some(next))
            {
                return Err(Error::backend(format!(
                    "list_messages of thread `{thread}` did not advance: \
                     a page returned no items or repeated its cursor"
                )));
            }
            for message in result.items {
                if window.len() == n {
                    window.pop_front();
                }
                window.push_back(message);
            }
            match result.next_cursor {
                Some(cursor) => page.cursor = Some(cursor),
                None => return Ok(window),
            }
        }
    }
}

/// `Ok` if `thread` belongs to `resource`, `not_found` otherwise (see `ensure_thread`).
fn check_owner(thread: &Thread, resource: &ResourceId) -> Result<()> {
    if thread.resource_id == *resource {
        Ok(())
    } else {
        Err(Error::not_found("thread", &thread.id))
    }
}

/// Makes the window a valid conversation to send to a model (see [`Memory::recall`]).
fn trim_window(window: &mut VecDeque<Message>) {
    drop_orphan_tool_results(window);
    if let Some(first_user) = window.iter().position(|m| m.role == Role::User) {
        window.drain(..first_user);
    }
    drop_unanswered_tool_calls(window);
}

/// Drops leading messages that answer tool calls cut off by the window: `Role::Tool`
/// messages and any message holding a [`ContentPart::ToolResult`]. A first message cannot
/// see an earlier call, so every result in it is an orphan.
fn drop_orphan_tool_results(window: &mut VecDeque<Message>) {
    while window.front().is_some_and(|m| {
        m.role == Role::Tool
            || m.content
                .iter()
                .any(|p| matches!(p, ContentPart::ToolResult { .. }))
    }) {
        window.pop_front();
    }
}

/// Drops the last assistant message holding tool calls, and everything after it, while
/// one of its calls has no [`ContentPart::ToolResult`] after it.
fn drop_unanswered_tool_calls(window: &mut VecDeque<Message>) {
    while let Some(index) = window.iter().rposition(|m| {
        m.role == Role::Assistant
            && m.content
                .iter()
                .any(|p| matches!(p, ContentPart::ToolCall { .. }))
    }) {
        let answered = window[index].content.iter().all(|part| match part {
            ContentPart::ToolCall { call_id, .. } => window.iter().skip(index + 1).any(|later| {
                later.content.iter().any(|p| {
                    matches!(p, ContentPart::ToolResult { call_id: answer, .. } if answer == call_id)
                })
            }),
            _ => true,
        });
        if answered {
            return;
        }
        window.truncate(index);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::id::{ToolCallId, ToolName};
    use serde_json::json;

    fn call(id: &str) -> Message {
        Message::new(
            Role::Assistant,
            vec![ContentPart::ToolCall {
                call_id: ToolCallId::try_from(id).unwrap(),
                name: ToolName::from_static("lookup"),
                arguments: json!({}),
            }],
        )
    }

    fn result(id: &str) -> Message {
        Message::new(
            Role::Tool,
            vec![ContentPart::ToolResult {
                call_id: ToolCallId::try_from(id).unwrap(),
                output: json!(1),
                is_error: false,
            }],
        )
    }

    #[test]
    fn drops_only_leading_tool_results() {
        let mut window: VecDeque<Message> = vec![
            result("c1"),
            result("c2"),
            Message::assistant("done"),
            call("c3"),
            result("c3"),
        ]
        .into();
        drop_orphan_tool_results(&mut window);
        assert_eq!(window.len(), 3);
        assert_eq!(window[0].text(), "done");
    }

    #[test]
    fn keeps_window_starting_with_a_call() {
        let mut window: VecDeque<Message> = vec![call("c1"), result("c1")].into();
        drop_orphan_tool_results(&mut window);
        assert_eq!(window.len(), 2);
    }

    #[test]
    fn window_starts_at_first_user_message() {
        let mut window: VecDeque<Message> = vec![
            result("c1"),
            Message::assistant("done"),
            Message::system("note"),
            Message::user("next"),
            Message::assistant("ok"),
        ]
        .into();
        trim_window(&mut window);
        let texts: Vec<_> = window.iter().map(Message::text).collect();
        assert_eq!(texts, ["next", "ok"]);
    }

    #[test]
    fn window_without_user_message_is_kept_after_tool_trimming() {
        let mut window: VecDeque<Message> = vec![
            result("c1"),
            Message::assistant("a"),
            Message::assistant("b"),
        ]
        .into();
        trim_window(&mut window);
        let texts: Vec<_> = window.iter().map(Message::text).collect();
        assert_eq!(texts, ["a", "b"]);
    }

    #[test]
    fn trailing_unanswered_tool_call_is_dropped() {
        let mut window: VecDeque<Message> = vec![Message::user("q"), call("c1")].into();
        trim_window(&mut window);
        assert_eq!(window.len(), 1);
        assert_eq!(window[0].role, Role::User);

        // A call answered only in part is dropped with its partial results.
        let mut both = call("c1");
        both.content.extend(call("c2").content);
        let mut window: VecDeque<Message> = vec![Message::user("q"), both, result("c1")].into();
        trim_window(&mut window);
        assert_eq!(window.len(), 1);
    }

    #[test]
    fn answered_tool_calls_are_kept() {
        let mut window: VecDeque<Message> = vec![
            Message::user("q"),
            call("c1"),
            result("c1"),
            Message::assistant("a"),
        ]
        .into();
        trim_window(&mut window);
        assert_eq!(window.len(), 4);
    }
}
