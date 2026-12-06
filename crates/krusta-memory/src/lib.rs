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
//! use krusta_core::id::{ResourceId, TenantId, ThreadId};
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
//!     let tenant = TenantId::local();
//!
//!     // First run: nothing to recall yet (the thread does not exist until `save`).
//!     assert_eq!(memory.recall(&tenant, &thread, &user).await?.len(), 0);
//!     memory
//!         .save(
//!             &tenant,
//!             &thread,
//!             &user,
//!             &[Message::user("My name is Ana."), Message::assistant("Hi Ana!")],
//!         )
//!         .await?;
//!
//!     // Second run: the first exchange is back in the context.
//!     let history = memory.recall(&tenant, &thread, &user).await?;
//!     assert_eq!(history.len(), 2);
//!     assert_eq!(history[0].text(), "My name is Ana.");
//!     Ok(())
//! }
//! ```
//!
//! # Resource isolation
//!
//! Every call names the tenant, the thread *and* the resource it acts for. Thread ids are
//! unique per tenant (RFC 0011), so a call never sees a thread of another tenant, and
//! [`save`](Memory::save) creates a missing thread in the tenant it names. A thread of
//! another resource is never read or written: the call fails with [`ErrorCode::NotFound`]. A
//! resource is not an owner: who may use a thread is checked by the caller of `Memory`
//! (the server checks the thread's owner before a run), and a resource id is scoped by
//! that owner (RFC 0006, "Resources").
//!
//! # Thread ids
//!
//! [`save`](Memory::save) creates a missing thread in the calling resource, and
//! [`recall`](Memory::recall) of a missing thread returns an empty history. So a caller
//! can tell a thread of another resource (`not_found`) from a missing one (empty history,
//! or a successful `save`), and the first resource to save under an id gets the thread.
//! Thread ids must therefore be unguessable (for example [`ThreadId::generate`]) or scoped
//! per resource (for example derived from the resource id), never taken unchecked from
//! end-user input.
//!
//! # System messages
//!
//! Agent instructions are not history: the agent runtime sends them on every run and does
//! not save them. A system message that the application does save is stored and recalled
//! like any other message, in its position, and counts towards the window.
//!
//! # Open questions
//!
//! - [`save`](Memory::save) checks the thread's resource, then appends. The store's append
//!   is not scoped to a resource, so if the thread is deleted and recreated in another
//!   resource between the check and the append, the messages land in the new thread.
//!   Closing this needs a resource-scoped append in [`ThreadStore`] (an RFC change).
//! - Tool results are matched to calls by call id anywhere later in the window. If a
//!   provider reuses a call id, a later result can "answer" an earlier, unanswered call,
//!   which is then kept. Matching only up to the next assistant message would be stricter.
//! - Pagination is checked for a page that repeats the cursor it was given, or is empty but
//!   has a next cursor. A store that cycles through several cursors is not detected and
//!   makes [`recall`](Memory::recall) loop.

use std::collections::{HashSet, VecDeque};
use std::fmt;
use std::sync::Arc;

use krusta_core::connector::{Thread, ThreadStore};
use krusta_core::id::{ResourceId, TenantId, ThreadId};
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
    /// The thread is read in `tenant` only: the same id in another tenant is another thread.
    ///
    /// Never writes: a thread that does not exist yields an empty history (only
    /// [`save`](Self::save) creates threads; see the crate docs on thread ids).
    ///
    /// Returns at most [`last_messages_limit`](Self::last_messages_limit) messages, trimmed
    /// so the model gets a valid conversation, so the result can be shorter than the limit:
    ///
    /// 1. Leading tool results whose tool call fell outside the window are dropped
    ///    (`Role::Tool` messages and messages holding a [`ContentPart::ToolResult`]). Such
    ///    a message is dropped whole, even a user message that also holds text.
    /// 2. Leading messages before the first [`Role::User`] message without tool results
    ///    are dropped. If the window holds no such message, the history is empty: providers
    ///    such as Anthropic require the conversation to start with a user message.
    /// 3. Every [`ContentPart::ToolCall`] that no later [`ContentPart::ToolResult`] answers
    ///    (a run that stopped mid tool call, earlier in the window or at its end) is
    ///    removed from its message; a message left empty is dropped. Answered calls of the
    ///    same message, their results and the messages after them are kept.
    /// 4. Trailing user messages without an assistant reply (a run that failed before the
    ///    model answered) are dropped, so the next run's user message does not follow
    ///    another user message.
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
    pub async fn recall(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        resource: &ResourceId,
    ) -> Result<Vec<Message>> {
        let Some(before) = self.store.get_thread(tenant, thread).await? else {
            return Ok(Vec::new());
        };
        check_resource(&before, resource)?;
        if self.last_messages == 0 {
            return Ok(Vec::new());
        }
        let mut window = self.last_window(tenant, thread).await?;
        match self.store.get_thread(tenant, thread).await? {
            Some(after)
                if after.resource_id == before.resource_id
                    && after.created_at == before.created_at => {}
            _ => return Err(Error::not_found("thread", thread)),
        }
        trim_window(&mut window);
        Ok(window.into())
    }

    /// Appends `messages` to the thread of `tenant`, in the order given, creating the thread
    /// (in `tenant`, owned by `resource`) if it does not exist.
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
        tenant: &TenantId,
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
        self.ensure_thread(tenant, thread, resource).await?;
        if messages.is_empty() {
            return Ok(());
        }
        self.store.append_messages(tenant, thread, messages).await
    }

    /// Makes sure `id` exists and belongs to `resource`, creating it if missing.
    ///
    /// A thread of another resource yields `not_found` rather than `unauthorized`, so the
    /// caller is not told which resource it is in. This does not hide that the id is taken:
    /// see the crate docs on thread ids.
    ///
    /// Two first calls can race to create the thread; the loser gets `conflict` from
    /// `create_thread`, reads the winner's thread and checks its resource like any other.
    async fn ensure_thread(
        &self,
        tenant: &TenantId,
        id: &ThreadId,
        resource: &ResourceId,
    ) -> Result<()> {
        if let Some(existing) = self.store.get_thread(tenant, id).await? {
            return check_resource(&existing, resource);
        }
        let mut created = Thread::new(resource.clone());
        created.id = id.clone();
        created.tenant_id = tenant.clone();
        match self.store.create_thread(&created).await {
            Ok(()) => Ok(()),
            Err(err) if err.code() == ErrorCode::Conflict => {
                let winner = self.store.get_thread(tenant, id).await?.ok_or_else(|| {
                    Error::conflict(format!(
                        "thread `{id}` was created and deleted concurrently"
                    ))
                })?;
                check_resource(&winner, resource)
            }
            Err(err) => Err(err),
        }
    }

    /// The last `last_messages` messages of the thread, oldest first.
    ///
    /// Walks every page and keeps a bounded queue: memory is O(window), time is
    /// O(messages in the thread). Fails with `backend` if the store's cursor does not
    /// advance, instead of looping forever.
    async fn last_window(&self, tenant: &TenantId, thread: &ThreadId) -> Result<VecDeque<Message>> {
        let n = self.last_messages;
        let mut window = VecDeque::with_capacity(n.min(MAX_PAGE_SIZE as usize));
        let mut page = PageRequest::first(MAX_PAGE_SIZE);
        loop {
            let result = self.store.list_messages(tenant, thread, &page).await?;
            if let Some(next) = &result.next_cursor
                && (result.items.is_empty() || page.cursor.as_ref() == Some(next))
            {
                return Err(Error::new(
                    ErrorCode::Backend,
                    format!(
                        "list_messages of thread `{thread}` did not advance: \
                         a page returned no items or repeated its cursor"
                    ),
                ));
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
fn check_resource(thread: &Thread, resource: &ResourceId) -> Result<()> {
    if thread.resource_id == *resource {
        Ok(())
    } else {
        Err(Error::not_found("thread", &thread.id))
    }
}

/// Makes the window a valid conversation to send to a model (see [`Memory::recall`]).
fn trim_window(window: &mut VecDeque<Message>) {
    drop_orphan_tool_results(window);
    match window
        .iter()
        .position(|m| m.role == Role::User && !has_tool_result(m))
    {
        Some(first_user) => drop(window.drain(..first_user)),
        None => window.clear(),
    }
    drop_unanswered_tool_calls(window);
    drop_trailing_user_messages(window);
}

/// Whether `message` holds a [`ContentPart::ToolResult`].
fn has_tool_result(message: &Message) -> bool {
    message
        .content
        .iter()
        .any(|p| matches!(p, ContentPart::ToolResult { .. }))
}

/// Drops leading messages that answer tool calls cut off by the window: `Role::Tool`
/// messages and any message holding a [`ContentPart::ToolResult`]. A first message cannot
/// see an earlier call, so every result in it is an orphan.
fn drop_orphan_tool_results(window: &mut VecDeque<Message>) {
    while window
        .front()
        .is_some_and(|m| m.role == Role::Tool || has_tool_result(m))
    {
        window.pop_front();
    }
}

/// Removes every [`ContentPart::ToolCall`] that no later message answers with a
/// [`ContentPart::ToolResult`] of the same call id, wherever it is in the window. A
/// message left with no content by this is dropped; other messages are kept, so complete
/// turns after an unanswered call stay.
fn drop_unanswered_tool_calls(window: &mut VecDeque<Message>) {
    let mut answered = HashSet::new();
    let mut emptied = vec![false; window.len()];
    // Walk newest first, so `answered` holds the results of the later messages only.
    for (message, emptied) in window.iter_mut().zip(emptied.iter_mut()).rev() {
        let before = message.content.len();
        message.content.retain(|part| match part {
            ContentPart::ToolCall { call_id, .. } => answered.contains(call_id),
            _ => true,
        });
        *emptied = before > 0 && message.content.is_empty();
        answered.extend(message.content.iter().filter_map(|part| match part {
            ContentPart::ToolResult { call_id, .. } => Some(call_id.clone()),
            _ => None,
        }));
    }
    let mut emptied = emptied.into_iter();
    window.retain(|_| !emptied.next().unwrap_or(false));
}

/// Drops trailing user messages (without tool results) that no assistant message answers,
/// so the new user message of the next run does not follow another user message.
fn drop_trailing_user_messages(window: &mut VecDeque<Message>) {
    while window
        .back()
        .is_some_and(|m| m.role == Role::User && !has_tool_result(m))
    {
        window.pop_back();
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

    fn texts(window: &VecDeque<Message>) -> Vec<String> {
        window.iter().map(Message::text).collect()
    }

    fn calls(ids: &[&str]) -> Message {
        let mut message = Message::new(Role::Assistant, Vec::new());
        for id in ids {
            message.content.extend(call(id).content);
        }
        message
    }

    fn call_ids(message: &Message) -> Vec<String> {
        message
            .content
            .iter()
            .filter_map(|p| match p {
                ContentPart::ToolCall { call_id, .. } => Some(call_id.to_string()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn window_without_user_message_is_empty() {
        let mut window: VecDeque<Message> = vec![
            result("c1"),
            Message::assistant("a"),
            Message::assistant("b"),
        ]
        .into();
        trim_window(&mut window);
        assert_eq!(window, Vec::<Message>::new());
    }

    #[test]
    fn leading_user_message_with_tool_result_is_dropped_whole() {
        let mut mixed = result("c0");
        mixed.role = Role::User;
        mixed.content.extend(Message::user("and also").content);
        let mut window: VecDeque<Message> =
            vec![mixed, Message::user("q"), Message::assistant("a")].into();
        trim_window(&mut window);
        assert_eq!(texts(&window), ["q", "a"]);
    }

    #[test]
    fn trailing_unanswered_tool_call_is_dropped() {
        let mut window: VecDeque<Message> = vec![
            Message::user("q1"),
            Message::assistant("a1"),
            Message::user("q2"),
            call("c1"),
        ]
        .into();
        trim_window(&mut window);
        // The call goes, then "q2" is a trailing user message without a reply.
        assert_eq!(texts(&window), ["q1", "a1"]);
    }

    #[test]
    fn earlier_unanswered_tool_call_keeps_later_turns() {
        let mut window: VecDeque<Message> = vec![
            Message::user("q1"),
            call("c1"),
            Message::user("q2"),
            Message::assistant("a2"),
            Message::user("q3"),
            Message::assistant("a3"),
        ]
        .into();
        trim_window(&mut window);
        assert_eq!(texts(&window), ["q1", "q2", "a2", "q3", "a3"]);
        assert!(window.iter().all(|m| call_ids(m).is_empty()));
    }

    #[test]
    fn partially_answered_calls_keep_only_answered_parts() {
        // Earlier in the window, with text next to the calls.
        let mut first = calls(&["c1", "c2", "c3"]);
        first.content.push(ContentPart::text("checking"));
        let mut window: VecDeque<Message> = vec![
            Message::user("q1"),
            first,
            result("c1"),
            result("c3"),
            Message::assistant("a1"),
            Message::user("q2"),
            calls(&["c4", "c5"]),
            result("c5"),
        ]
        .into();
        trim_window(&mut window);
        assert_eq!(window.len(), 8);
        assert_eq!(call_ids(&window[1]), ["c1", "c3"]);
        assert_eq!(window[1].text(), "checking");
        // At the end of the window.
        assert_eq!(call_ids(&window[6]), ["c5"]);
        assert_eq!(window[7].role, Role::Tool);
    }

    #[test]
    fn trailing_user_messages_without_reply_are_dropped() {
        let mut window: VecDeque<Message> = vec![
            Message::user("q1"),
            Message::assistant("a1"),
            Message::user("q2"),
            Message::user("q3"),
        ]
        .into();
        trim_window(&mut window);
        assert_eq!(texts(&window), ["q1", "a1"]);

        let mut window: VecDeque<Message> = vec![Message::user("q")].into();
        trim_window(&mut window);
        assert_eq!(window, Vec::<Message>::new());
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
