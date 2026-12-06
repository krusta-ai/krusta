//! Behaviour of `Memory` over the in-process `MemoryStore`.

#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use krusta_core::connector::{Store, Thread, ThreadStore};
use krusta_core::id::{ResourceId, ThreadId, ToolCallId, ToolName};
use krusta_core::memory::MemoryStore;
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::page::{Page, PageRequest};
use krusta_core::{ErrorCode, Result, async_trait};
use krusta_memory::Memory;
use serde_json::json;

fn ids(thread: &str, resource: &str) -> (ThreadId, ResourceId) {
    (
        ThreadId::try_from(thread).unwrap(),
        ResourceId::try_from(resource).unwrap(),
    )
}

fn texts(messages: &[Message]) -> Vec<String> {
    messages.iter().map(Message::text).collect()
}

fn tool_call(id: &str) -> Message {
    Message::new(
        Role::Assistant,
        vec![ContentPart::ToolCall {
            call_id: ToolCallId::try_from(id).unwrap(),
            name: ToolName::from_static("lookup"),
            arguments: json!({}),
        }],
    )
}

fn tool_result(id: &str) -> Message {
    Message::new(
        Role::Tool,
        vec![ContentPart::ToolResult {
            call_id: ToolCallId::try_from(id).unwrap(),
            output: json!("ok"),
            is_error: false,
        }],
    )
}

#[tokio::test]
async fn second_call_sees_first_exchange() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let memory = Memory::new(store.clone());
    let (thread, user) = ids("thr_1", "user_1");

    assert!(memory.recall(&thread, &user).await.unwrap().is_empty());
    let created = store.get_thread(&thread).await.unwrap().unwrap();
    assert_eq!(created.resource_id, user);

    memory
        .save(
            &thread,
            &user,
            &[Message::user("hi"), Message::assistant("hello")],
        )
        .await
        .unwrap();
    let history = memory.recall(&thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["hi", "hello"]);
    assert_eq!(history[0].role, Role::User);
    assert_eq!(history[1].role, Role::Assistant);
}

#[tokio::test]
async fn other_resource_cannot_read_or_write() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store.clone());
    let (thread, owner) = ids("thr_1", "user_1");
    let (_, intruder) = ids("thr_1", "user_2");
    memory
        .save(&thread, &owner, &[Message::user("secret")])
        .await
        .unwrap();

    let read = memory.recall(&thread, &intruder).await.unwrap_err();
    assert_eq!(read.code(), ErrorCode::NotFound);
    let write = memory
        .save(&thread, &intruder, &[Message::user("injected")])
        .await
        .unwrap_err();
    assert_eq!(write.code(), ErrorCode::NotFound);

    let thread_record = store.get_thread(&thread).await.unwrap().unwrap();
    assert_eq!(thread_record.resource_id, owner);
    let history = memory.recall(&thread, &owner).await.unwrap();
    assert_eq!(texts(&history), ["secret"]);
}

#[tokio::test]
async fn zero_window_returns_nothing_but_checks_owner() {
    let store = Arc::new(MemoryStore::new());
    let (thread, owner) = ids("thr_1", "user_1");
    let (_, intruder) = ids("thr_1", "user_2");
    Memory::new(store.clone())
        .save(&thread, &owner, &[Message::user("a")])
        .await
        .unwrap();

    let memory = Memory::new(store).last_messages(0);
    assert!(memory.recall(&thread, &owner).await.unwrap().is_empty());
    let err = memory.recall(&thread, &intruder).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn window_size_is_respected_across_pages() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store).last_messages(3);
    let (thread, user) = ids("thr_1", "user_1");
    // More than one page of `list_messages` (pages hold at most 1000 items).
    let messages: Vec<Message> = (0..2_500).map(|i| Message::user(i.to_string())).collect();
    memory.save(&thread, &user, &messages).await.unwrap();

    let history = memory.recall(&thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["2497", "2498", "2499"]);
    assert_eq!(Memory::new(Arc::new(MemoryStore::new())).window(), 20);
}

#[tokio::test]
async fn orphan_tool_results_are_trimmed() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store).last_messages(4);
    let (thread, user) = ids("thr_1", "user_1");
    let messages = [
        Message::user("weather?"),
        tool_call("c1"),
        tool_result("c1"),
        tool_result("c1b"),
        Message::assistant("sunny"),
        Message::user("thanks"),
    ];
    memory.save(&thread, &user, &messages).await.unwrap();

    // The last 4 are [result c1, result c1b, "sunny", "thanks"]; the call is cut off.
    let history = memory.recall(&thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["sunny", "thanks"]);

    // A window that keeps the call keeps its results.
    let history = memory
        .clone()
        .last_messages(5)
        .recall(&thread, &user)
        .await
        .unwrap();
    assert_eq!(history.len(), 5);
    assert_eq!(history[0].role, Role::Assistant);
    assert_eq!(history[1].role, Role::Tool);
}

#[tokio::test]
async fn save_keeps_order_across_calls() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store);
    let (thread, user) = ids("thr_1", "user_1");
    let first = [
        Message::user("1"),
        tool_call("c"),
        tool_result("c"),
        Message::assistant("2"),
    ];
    memory.save(&thread, &user, &first).await.unwrap();
    memory
        .save(
            &thread,
            &user,
            &[Message::user("3"), Message::assistant("4")],
        )
        .await
        .unwrap();

    let history = memory.recall(&thread, &user).await.unwrap();
    let got: Vec<_> = history.iter().map(|m| m.id.clone()).collect();
    let mut want: Vec<_> = first.iter().map(|m| m.id.clone()).collect();
    want.extend(history[4..].iter().map(|m| m.id.clone()));
    assert_eq!(got, want);
    assert_eq!(texts(&history[4..]), ["3", "4"]);
}

#[tokio::test]
async fn unknown_parts_are_rejected_without_changes() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store.clone());
    let (thread, user) = ids("thr_1", "user_1");
    let bad = Message::new(Role::User, vec![ContentPart::Unknown]);
    let err = memory
        .save(&thread, &user, &[Message::user("ok"), bad])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(store.get_thread(&thread).await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_calls_on_a_new_thread_succeed() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store);
    let (thread, user) = ids("thr_new", "user_1");

    let tasks: Vec<_> = (0..16)
        .map(|i| {
            let (memory, thread, user) = (memory.clone(), thread.clone(), user.clone());
            tokio::spawn(async move {
                if i % 2 == 0 {
                    memory.recall(&thread, &user).await.map(|_| ())
                } else {
                    memory
                        .save(&thread, &user, &[Message::user(i.to_string())])
                        .await
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    assert_eq!(memory.recall(&thread, &user).await.unwrap().len(), 8);
}

/// A store whose first `get_thread` misses, as if another caller created the thread
/// between our read and our create: forces the `conflict` path deterministically.
struct StaleFirstRead {
    inner: MemoryStore,
    missed: AtomicBool,
}

#[async_trait]
impl ThreadStore for StaleFirstRead {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        self.inner.create_thread(thread).await
    }
    async fn get_thread(&self, id: &ThreadId) -> Result<Option<Thread>> {
        if self.missed.swap(true, Ordering::SeqCst) {
            self.inner.get_thread(id).await
        } else {
            Ok(None)
        }
    }
    async fn list_threads(
        &self,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.inner.list_threads(resource, page).await
    }
    async fn delete_thread(&self, id: &ThreadId) -> Result<()> {
        self.inner.delete_thread(id).await
    }
    async fn append_messages(&self, thread: &ThreadId, messages: &[Message]) -> Result<()> {
        self.inner.append_messages(thread, messages).await
    }
    async fn list_messages(&self, thread: &ThreadId, page: &PageRequest) -> Result<Page<Message>> {
        self.inner.list_messages(thread, page).await
    }
}

#[tokio::test]
async fn lost_creation_race_rereads_and_checks_owner() {
    let (thread, owner) = ids("thr_1", "user_1");
    let (_, intruder) = ids("thr_1", "user_2");

    for (caller, expected) in [(&owner, None), (&intruder, Some(ErrorCode::NotFound))] {
        let store = StaleFirstRead {
            inner: MemoryStore::new(),
            missed: AtomicBool::new(false),
        };
        let mut existing = Thread::new(owner.clone());
        existing.id = thread.clone();
        store.inner.create_thread(&existing).await.unwrap();

        let memory = Memory::new(Arc::new(store));
        let got = memory.recall(&thread, caller).await.err().map(|e| e.code());
        assert_eq!(got, expected);
    }
}
