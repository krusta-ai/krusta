//! Behaviour of `Memory` over the in-process `MemoryStore`.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use krusta_core::connector::{Store, Thread, ThreadStore};
use krusta_core::id::{ResourceId, TenantId, ThreadId, ToolCallId, ToolName};
use krusta_core::memory::MemoryStore;
use krusta_core::message::{ContentPart, MediaSource, Message, Role};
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

    assert_eq!(
        memory.recall(&local(), &thread, &user).await.unwrap(),
        Vec::<krusta_core::message::Message>::new()
    );
    assert!(store.get_thread(&local(), &thread).await.unwrap().is_none());

    memory
        .save(
            &local(),
            &thread,
            &user,
            &[Message::user("hi"), Message::assistant("hello")],
        )
        .await
        .unwrap();
    let created = store.get_thread(&local(), &thread).await.unwrap().unwrap();
    assert_eq!(created.resource_id, user);
    let history = memory.recall(&local(), &thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["hi", "hello"]);
    assert_eq!(history[0].role, Role::User);
    assert_eq!(history[1].role, Role::Assistant);
}

#[tokio::test]
async fn same_thread_id_in_two_tenants_keeps_two_histories() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let memory = Memory::new(store.clone());
    let (thread, user) = ids("thr_1", "user_1");
    let acme = TenantId::try_from("acme").unwrap();

    memory
        .save(
            &acme,
            &thread,
            &user,
            &[Message::user("acme"), Message::assistant("a")],
        )
        .await
        .unwrap();
    assert_eq!(
        memory.recall(&local(), &thread, &user).await.unwrap(),
        Vec::<Message>::new()
    );
    memory
        .save(
            &local(),
            &thread,
            &user,
            &[Message::user("ours"), Message::assistant("o")],
        )
        .await
        .unwrap();

    let created = store.get_thread(&acme, &thread).await.unwrap().unwrap();
    assert_eq!(created.tenant_id, acme);
    let theirs = memory.recall(&acme, &thread, &user).await.unwrap();
    assert_eq!(texts(&theirs), ["acme", "a"]);
    let ours = memory.recall(&local(), &thread, &user).await.unwrap();
    assert_eq!(texts(&ours), ["ours", "o"]);
}

#[tokio::test]
async fn other_resource_cannot_read_or_write() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store.clone());
    let (thread, owner) = ids("thr_1", "user_1");
    let (_, intruder) = ids("thr_1", "user_2");
    memory
        .save(
            &local(),
            &thread,
            &owner,
            &[Message::user("secret"), Message::assistant("noted")],
        )
        .await
        .unwrap();

    let read = memory
        .recall(&local(), &thread, &intruder)
        .await
        .unwrap_err();
    assert_eq!(read.code(), ErrorCode::NotFound);
    let write = memory
        .save(&local(), &thread, &intruder, &[Message::user("injected")])
        .await
        .unwrap_err();
    assert_eq!(write.code(), ErrorCode::NotFound);

    let thread_record = store.get_thread(&local(), &thread).await.unwrap().unwrap();
    assert_eq!(thread_record.resource_id, owner);
    let history = memory.recall(&local(), &thread, &owner).await.unwrap();
    assert_eq!(texts(&history), ["secret", "noted"]);
}

#[tokio::test]
async fn recall_never_creates_the_thread() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store.clone());
    let (thread, owner) = ids("thr_1", "user_1");
    let (_, other) = ids("thr_1", "user_2");

    // Recalling a missing id, even with a zero window, neither creates nor claims it.
    assert_eq!(
        memory.recall(&local(), &thread, &other).await.unwrap(),
        Vec::<krusta_core::message::Message>::new()
    );
    let off = memory.clone().last_messages(0);
    assert_eq!(
        off.recall(&local(), &thread, &other).await.unwrap(),
        Vec::<krusta_core::message::Message>::new()
    );
    assert!(store.get_thread(&local(), &thread).await.unwrap().is_none());

    memory
        .save(&local(), &thread, &owner, &[Message::user("mine")])
        .await
        .unwrap();
    let owner_of = store
        .get_thread(&local(), &thread)
        .await
        .unwrap()
        .unwrap()
        .resource_id;
    assert_eq!(owner_of, owner);
}

#[tokio::test]
async fn zero_window_returns_nothing_but_checks_owner() {
    let store = Arc::new(MemoryStore::new());
    let (thread, owner) = ids("thr_1", "user_1");
    let (_, intruder) = ids("thr_1", "user_2");
    Memory::new(store.clone())
        .save(&local(), &thread, &owner, &[Message::user("a")])
        .await
        .unwrap();

    let memory = Memory::new(store).last_messages(0);
    assert_eq!(
        memory.recall(&local(), &thread, &owner).await.unwrap(),
        Vec::<krusta_core::message::Message>::new()
    );
    let err = memory
        .recall(&local(), &thread, &intruder)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn window_size_is_respected_across_pages() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store).last_messages(4);
    let (thread, user) = ids("thr_1", "user_1");
    // More than one page of `list_messages` (pages hold at most 1000 items).
    let messages: Vec<Message> = (0..2_500)
        .map(|i| {
            if i % 2 == 0 {
                Message::user(i.to_string())
            } else {
                Message::assistant(i.to_string())
            }
        })
        .collect();
    memory
        .save(&local(), &thread, &user, &messages)
        .await
        .unwrap();

    let history = memory.recall(&local(), &thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["2496", "2497", "2498", "2499"]);
    assert_eq!(
        Memory::new(Arc::new(MemoryStore::new())).last_messages_limit(),
        20
    );
}

#[tokio::test]
async fn orphan_tool_results_are_trimmed() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store).last_messages(5);
    let (thread, user) = ids("thr_1", "user_1");
    let messages = [
        Message::user("weather?"),
        tool_call("c1"),
        tool_result("c1"),
        tool_result("c1b"),
        Message::assistant("sunny"),
        Message::user("thanks"),
        Message::assistant("welcome"),
    ];
    memory
        .save(&local(), &thread, &user, &messages)
        .await
        .unwrap();

    // The last 5 are [result c1, result c1b, "sunny", "thanks", "welcome"]: the call is
    // cut off, so its results go, and the window then starts at the first user message.
    let history = memory.recall(&local(), &thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["thanks", "welcome"]);

    // A window that keeps the call (and the user message before it) keeps its results.
    let history = memory
        .clone()
        .last_messages(7)
        .recall(&local(), &thread, &user)
        .await
        .unwrap();
    assert_eq!(history.len(), 7);
    assert_eq!(history[0].role, Role::User);
    assert_eq!(history[1].role, Role::Assistant);
    assert_eq!(history[2].role, Role::Tool);
}

#[tokio::test]
async fn trailing_unanswered_tool_call_is_not_recalled() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store);
    let (thread, user) = ids("thr_1", "user_1");
    // A run that stopped after the model asked for a tool.
    let messages = [
        Message::user("hi"),
        Message::assistant("hello"),
        Message::user("weather?"),
        tool_call("c1"),
    ];
    memory
        .save(&local(), &thread, &user, &messages)
        .await
        .unwrap();

    // The call goes, and so does the question it was meant to answer.
    let history = memory.recall(&local(), &thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["hi", "hello"]);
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
    memory.save(&local(), &thread, &user, &first).await.unwrap();
    memory
        .save(
            &local(),
            &thread,
            &user,
            &[Message::user("3"), Message::assistant("4")],
        )
        .await
        .unwrap();

    let history = memory.recall(&local(), &thread, &user).await.unwrap();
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
        .save(&local(), &thread, &user, &[Message::user("ok"), bad])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(store.get_thread(&local(), &thread).await.unwrap().is_none());
}

#[tokio::test]
async fn images_with_an_unknown_source_are_rejected_without_changes() {
    let store = Arc::new(MemoryStore::new());
    let memory = Memory::new(store.clone());
    let (thread, user) = ids("thr_1", "user_1");
    memory
        .save(
            &local(),
            &thread,
            &user,
            &[Message::user("first"), Message::assistant("reply")],
        )
        .await
        .unwrap();
    let bad = Message::new(
        Role::User,
        vec![ContentPart::Image {
            media_type: "image/png".into(),
            source: MediaSource::Unknown,
        }],
    );
    let err = memory
        .save(&local(), &thread, &user, &[Message::user("ok"), bad])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let history = memory.recall(&local(), &thread, &user).await.unwrap();
    assert_eq!(texts(&history), ["first", "reply"]);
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
                    memory.recall(&local(), &thread, &user).await.map(|_| ())
                } else {
                    memory
                        .save(
                            &local(),
                            &thread,
                            &user,
                            &[Message::user(i.to_string()), Message::assistant("ok")],
                        )
                        .await
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap().unwrap();
    }
    assert_eq!(
        memory.recall(&local(), &thread, &user).await.unwrap().len(),
        16
    );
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
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        if self.missed.swap(true, Ordering::SeqCst) {
            self.inner.get_thread(tenant, id).await
        } else {
            Ok(None)
        }
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &krusta_core::connector::ThreadFilter,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.inner.list_threads(tenant, resource, page).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        self.inner.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        self.inner.append_messages(tenant, thread, messages).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        self.inner.list_messages(tenant, thread, page).await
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
        let got = memory
            .save(&local(), &thread, caller, &[Message::user("x")])
            .await
            .err()
            .map(|e| e.code());
        assert_eq!(got, expected);
    }
}

/// A store that answers `get_thread` and `list_messages` from scripts while they last,
/// then from an inner `MemoryStore`.
#[derive(Default)]
struct Scripted {
    inner: MemoryStore,
    threads: Mutex<VecDeque<Option<Thread>>>,
    pages: Mutex<VecDeque<Page<Message>>>,
}

#[async_trait]
impl ThreadStore for Scripted {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        self.inner.create_thread(thread).await
    }
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        let scripted = self.threads.lock().unwrap().pop_front();
        match scripted {
            Some(thread) => Ok(thread),
            None => self.inner.get_thread(tenant, id).await,
        }
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &krusta_core::connector::ThreadFilter,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.inner.list_threads(tenant, resource, page).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        self.inner.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        self.inner.append_messages(tenant, thread, messages).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        let scripted = self.pages.lock().unwrap().pop_front();
        match scripted {
            Some(page) => Ok(page),
            None => self.inner.list_messages(tenant, thread, page).await,
        }
    }
}

fn page(items: Vec<Message>, next: Option<&str>) -> Page<Message> {
    Page {
        items,
        next_cursor: next.map(str::to_owned),
    }
}

#[tokio::test]
async fn stuck_pagination_is_a_backend_error() {
    let (thread, user) = ids("thr_1", "user_1");
    let stuck = [
        // The second page repeats the cursor it was asked with.
        vec![
            page(vec![Message::user("a")], Some("p2")),
            page(vec![Message::user("b")], Some("p2")),
        ],
        // An empty page that still promises more.
        vec![page(Vec::new(), Some("p2"))],
    ];
    for pages in stuck {
        let store = Scripted::default();
        let mut existing = Thread::new(user.clone());
        existing.id = thread.clone();
        store.inner.create_thread(&existing).await.unwrap();
        *store.pages.lock().unwrap() = pages.into();

        let err = Memory::new(Arc::new(store))
            .recall(&local(), &thread, &user)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }

    // A well-formed multi-page walk still works.
    let store = Scripted::default();
    let mut existing = Thread::new(user.clone());
    existing.id = thread.clone();
    store.inner.create_thread(&existing).await.unwrap();
    *store.pages.lock().unwrap() = vec![
        page(vec![Message::user("a")], Some("p2")),
        page(vec![Message::assistant("b")], None),
    ]
    .into();
    let history = Memory::new(Arc::new(store))
        .recall(&local(), &thread, &user)
        .await
        .unwrap();
    assert_eq!(texts(&history), ["a", "b"]);
}

#[tokio::test]
async fn thread_replaced_during_recall_is_not_found() {
    let (thread, owner) = ids("thr_1", "user_1");
    let (_, other) = ids("thr_1", "user_2");
    let mut original = Thread::new(owner.clone());
    original.id = thread.clone();
    let mut new_owner = original.clone();
    new_owner.resource_id = other;
    let mut recreated = original.clone();
    recreated.created_at = krusta_core::time::Timestamp(0);

    // The second read (after the messages) sees the thread deleted, given to another
    // resource, or deleted and recreated by the same one.
    for second_read in [None, Some(new_owner), Some(recreated)] {
        let store = Scripted::default();
        store.inner.create_thread(&original).await.unwrap();
        store
            .inner
            .append_messages(&local(), &thread, &[Message::user("old")])
            .await
            .unwrap();
        *store.threads.lock().unwrap() = vec![Some(original.clone()), second_read].into();

        let err = Memory::new(Arc::new(store))
            .recall(&local(), &thread, &owner)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::NotFound);
    }
}

/// The `default` tenant.
fn local() -> TenantId {
    TenantId::local()
}
