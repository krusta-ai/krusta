//! In-process reference backends.
//!
//! [`MemoryStore`] and [`MemoryCache`] keep everything in the process memory. They are the
//! default for `krusta dev` and tests, and the reference the conformance suite is written
//! against: a new backend should behave exactly like them.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::connector::{Cache, Checkpoint, RunStore, Thread, ThreadStore};
use crate::error::{Error, ErrorCode, Result};
use crate::id::{ResourceId, RunId, ThreadId};
use crate::message::Message;
use crate::page::{Page, PageRequest};
use crate::run::Run;

/// Locks a mutex, turning a poisoned lock (a panic in another thread) into an error
/// instead of propagating the panic.
fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>> {
    mutex.lock().map_err(|_: PoisonError<_>| {
        Error::new(ErrorCode::Internal, "memory backend lock poisoned")
    })
}

/// Offset-based cursor: good enough for memory, opaque to callers.
fn paginate<T: Clone>(items: &[T], page: &PageRequest) -> Result<Page<T>> {
    let start = match &page.cursor {
        Some(cursor) => cursor
            .parse::<usize>()
            .map_err(|_| Error::invalid_input("invalid cursor"))?,
        None => 0,
    };
    let end = start
        .saturating_add(page.effective_limit())
        .min(items.len());
    let slice = items.get(start..end).unwrap_or_default();
    let next_cursor = (end < items.len()).then(|| end.to_string());
    Ok(Page {
        items: slice.to_vec(),
        next_cursor,
    })
}

#[derive(Default)]
struct StoreState {
    threads: HashMap<ThreadId, Thread>,
    messages: HashMap<ThreadId, Vec<Message>>,
    runs: HashMap<RunId, Run>,
    checkpoints: HashMap<RunId, BTreeMap<u64, Checkpoint>>,
}

/// A [`Store`](crate::connector::Store) in process memory. Data is lost on exit.
///
/// ```
/// use krusta_core::connector::{Thread, ThreadStore};
/// use krusta_core::id::ResourceId;
/// use krusta_core::memory::MemoryStore;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> krusta_core::Result<()> {
///     let store = MemoryStore::new();
///     let thread = Thread::new(ResourceId::try_from("user_1")?);
///     store.create_thread(&thread).await?;
///     assert_eq!(store.get_thread(&thread.id).await?, Some(thread));
///     Ok(())
/// }
/// ```
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<StoreState>,
}

impl MemoryStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl ThreadStore for MemoryStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let mut state = lock(&self.state)?;
        if state.threads.contains_key(&thread.id) {
            return Err(Error::conflict(format!(
                "thread `{}` already exists",
                thread.id
            )));
        }
        state.threads.insert(thread.id.clone(), thread.clone());
        Ok(())
    }

    async fn get_thread(&self, id: &ThreadId) -> Result<Option<Thread>> {
        Ok(lock(&self.state)?.threads.get(id).cloned())
    }

    async fn list_threads(
        &self,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        let state = lock(&self.state)?;
        let mut threads: Vec<Thread> = state
            .threads
            .values()
            .filter(|t| &t.resource_id == resource)
            .cloned()
            .collect();
        // Newest first; the id breaks ties so the order is stable across calls.
        threads.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        paginate(&threads, page)
    }

    async fn delete_thread(&self, id: &ThreadId) -> Result<()> {
        let mut state = lock(&self.state)?;
        state.threads.remove(id);
        state.messages.remove(id);
        Ok(())
    }

    async fn append_messages(&self, thread: &ThreadId, messages: &[Message]) -> Result<()> {
        let mut state = lock(&self.state)?;
        if !state.threads.contains_key(thread) {
            return Err(Error::not_found("thread", thread));
        }
        state
            .messages
            .entry(thread.clone())
            .or_default()
            .extend_from_slice(messages);
        Ok(())
    }

    async fn list_messages(&self, thread: &ThreadId, page: &PageRequest) -> Result<Page<Message>> {
        let state = lock(&self.state)?;
        let messages = state
            .messages
            .get(thread)
            .map(Vec::as_slice)
            .unwrap_or_default();
        paginate(messages, page)
    }
}

#[async_trait]
impl RunStore for MemoryStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        lock(&self.state)?.runs.insert(run.id.clone(), run.clone());
        Ok(())
    }

    async fn get_run(&self, id: &RunId) -> Result<Option<Run>> {
        Ok(lock(&self.state)?.runs.get(id).cloned())
    }

    async fn put_checkpoint(&self, checkpoint: &Checkpoint) -> Result<()> {
        let mut state = lock(&self.state)?;
        let history = state
            .checkpoints
            .entry(checkpoint.run_id.clone())
            .or_default();
        let expected = history.last_key_value().map_or(0, |(seq, _)| seq + 1);
        if checkpoint.seq != expected {
            return Err(Error::conflict(format!(
                "checkpoint seq {} for run `{}`, expected {expected}",
                checkpoint.seq, checkpoint.run_id
            )));
        }
        history.insert(checkpoint.seq, checkpoint.clone());
        Ok(())
    }

    async fn latest_checkpoint(&self, run: &RunId) -> Result<Option<Checkpoint>> {
        let state = lock(&self.state)?;
        Ok(state
            .checkpoints
            .get(run)
            .and_then(|history| history.last_key_value())
            .map(|(_, checkpoint)| checkpoint.clone()))
    }
}

/// A cached value and when it expires.
type CacheEntry = (Vec<u8>, Option<Instant>);

/// A [`Cache`] in process memory, with expiry.
#[derive(Default)]
pub struct MemoryCache {
    entries: Mutex<HashMap<String, CacheEntry>>,
}

impl MemoryCache {
    /// An empty cache.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Cache for MemoryCache {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut entries = lock(&self.entries)?;
        let expired = entries
            .get(key)
            .is_some_and(|(_, expires)| expires.is_some_and(|at| at <= Instant::now()));
        if expired {
            entries.remove(key);
        }
        Ok(entries.get(key).map(|(value, _)| value.clone()))
    }

    async fn set(&self, key: &str, value: Vec<u8>, ttl: Option<Duration>) -> Result<()> {
        // A TTL too large to represent means "never expires", not a panic.
        let expires = ttl.and_then(|ttl| Instant::now().checked_add(ttl));
        lock(&self.entries)?.insert(key.to_owned(), (value, expires));
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<()> {
        lock(&self.entries)?.remove(key);
        Ok(())
    }
}
