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
//!     let thread = ThreadId::try_from("thr_support_1")?;
//!     let user = ResourceId::try_from("user_1")?;
//!
//!     // First run: nothing to recall yet (the thread is created on first use).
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
//! [`ErrorCode::NotFound`], exactly as if the thread did not exist.
//!
//! # System messages
//!
//! Agent instructions are not history: the agent runtime sends them on every run and does
//! not save them. A system message that the application does save is stored and recalled
//! like any other message, in its position, and counts towards the window.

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
    /// `0` turns recall off: it still checks (and creates) the thread, then returns nothing.
    #[must_use]
    pub fn last_messages(mut self, n: usize) -> Self {
        self.last_messages = n;
        self
    }

    /// The configured window size (see [`last_messages`](Self::last_messages)).
    pub fn window(&self) -> usize {
        self.last_messages
    }

    /// Loads the thread's recent history, oldest first, to put before the new user message.
    ///
    /// Creates the thread, owned by `resource`, if it does not exist. Returns at most
    /// [`window`](Self::window) messages. If the window would start with tool results whose
    /// tool call fell outside it, those results are dropped, so the history never opens
    /// with an answer to a call the model cannot see; the result can then be shorter than
    /// the window.
    ///
    /// # Errors
    ///
    /// - [`ErrorCode::NotFound`] if the thread belongs to another resource. Nothing is read.
    /// - Any error of the store.
    pub async fn recall(&self, thread: &ThreadId, resource: &ResourceId) -> Result<Vec<Message>> {
        self.ensure_thread(thread, resource).await?;
        if self.last_messages == 0 {
            return Ok(Vec::new());
        }
        let mut window = self.last_window(thread).await?;
        drop_orphan_tool_results(&mut window);
        Ok(window.into())
    }

    /// Appends `messages` to the thread, in the order given, creating the thread (owned by
    /// `resource`) if it does not exist.
    ///
    /// The append is atomic: all messages are stored or none. An empty slice only ensures
    /// the thread exists.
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
    /// A thread owned by another resource yields `not_found` rather than `unauthorized`:
    /// a caller must not learn that another resource's thread id exists, and from its point
    /// of view there is no such thread for it.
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
    /// `list_messages` only pages oldest first, so this walks every page and keeps a
    /// bounded queue: memory is O(window), time is O(messages in the thread).
    async fn last_window(&self, thread: &ThreadId) -> Result<VecDeque<Message>> {
        let n = self.last_messages;
        let mut window = VecDeque::with_capacity(n.min(MAX_PAGE_SIZE as usize));
        let mut page = PageRequest::first(MAX_PAGE_SIZE);
        loop {
            let result = self.store.list_messages(thread, &page).await?;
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
}
