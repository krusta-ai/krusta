//! In-process reference backends.
//!
//! [`MemoryStore`], [`MemoryCache`], [`MemoryVectorStore`], [`MemoryBlobStore`],
//! [`MemoryQueue`], [`MemoryAuditSink`], [`MemoryTraceStore`] and [`MemoryDatasetStore`] keep everything in the process memory. They are
//! the default for `krusta dev` and tests, and the reference the conformance suite is
//! written against: a new backend should behave exactly like them.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;

mod dataset;
mod trace;

pub use dataset::MemoryDatasetStore;
pub use trace::{DEFAULT_MEMORY_TRACES, MemoryTraceStore};

use serde_json::{Map, Value};

use crate::audit::AuditEvent;
use crate::claim::{
    ClaimOutcome, ClaimTtl, Fence, LapsedCursor, NamedLease, RunClaim, ensure_fence_for,
    lapse_grace,
};
use crate::connector::{
    AuditSink, Blob, BlobMeta, BlobStore, Cache, Checkpoint, DistanceMetric, Filter, Job, Lease,
    NewJob, Queue, QueuedRun, Resource, RunStore, Thread, ThreadStore, VectorMatch, VectorQuery,
    VectorRecord, VectorStore, ensure_same_tenant, resource_owner_key,
};
use crate::error::{Error, Result};
use crate::id::{JobId, LeaseName, ResourceId, RunId, TenantId, ThreadId, WorkerId};
use crate::journal::{StepRecord, StepState};
use crate::message::{BlobKey, Message};
use crate::page::{Page, PageRequest};
use crate::principal::PrincipalKey;
use crate::run::{Run, RunStatus};
use crate::time::Timestamp;

/// Locks a mutex, turning a poisoned lock (a panic in another thread) into an error
/// instead of propagating the panic.
fn lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>> {
    mutex
        .lock()
        .map_err(|_: PoisonError<_>| Error::internal("memory backend lock poisoned"))
}

/// Offset-based cursor: good enough for memory, opaque to callers.
fn paginate<T: Clone>(items: &[T], page: &PageRequest) -> Result<Page<T>> {
    let start = match &page.cursor {
        Some(cursor) => cursor
            .parse::<usize>()
            .map_err(|err| Error::invalid_input("invalid cursor").with_source(err))?,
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

/// A thread, run or queued-run key: ids are unique per tenant (RFC 0011).
type Key<Id> = (TenantId, Id);

fn key<Id: Clone>(tenant: &TenantId, id: &Id) -> Key<Id> {
    (tenant.clone(), id.clone())
}

#[derive(Default)]
struct StoreState {
    threads: HashMap<Key<ThreadId>, Thread>,
    messages: HashMap<Key<ThreadId>, Vec<Message>>,
    runs: HashMap<Key<RunId>, Run>,
    checkpoints: HashMap<Key<RunId>, BTreeMap<u64, Checkpoint>>,
    queued_runs: HashMap<Key<RunId>, QueuedRun>,
    /// Resources by `(tenant, owner key, id)`; the owner key is empty for no owner.
    resources: HashMap<(TenantId, String, ResourceId), Resource>,
    /// The latest claim of each run; kept after a release so generations keep growing.
    claims: HashMap<Key<RunId>, StoredClaim>,
    /// Named leases that are held or were held; a released one is removed.
    leases: HashMap<LeaseName, NamedLease>,
    /// The journal of each run, by `seq`.
    steps: HashMap<Key<RunId>, BTreeMap<u64, StepRecord>>,
}

/// A run's latest claim.
struct StoredClaim {
    claim: RunClaim,
    released: bool,
}

impl StoredClaim {
    /// Whether `fence` may write: the claim has its generation and was not released.
    fn is_current(&self, fence: &Fence) -> bool {
        !self.released && self.claim.generation == fence.generation()
    }
}

impl StoreState {
    /// `conflict` unless `fence` is current for its run in `tenant`.
    fn ensure_current(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        match self.claims.get(&key(tenant, fence.run_id())) {
            Some(stored) if stored.is_current(fence) => Ok(()),
            _ => Err(stale(fence)),
        }
    }

    /// The checkpoint rule of `put_checkpoint`: `seq` must be the next one.
    fn put_checkpoint(&mut self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        let history = self
            .checkpoints
            .entry(key(tenant, &checkpoint.run_id))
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

    /// The rule of `transition_run`, after its checks.
    fn transition(&mut self, tenant: &TenantId, id: &RunId, from: RunStatus, to: &Run) -> bool {
        match self.runs.get_mut(&key(tenant, id)) {
            Some(run) if run.status() == from => {
                *run = to.clone();
                true
            }
            _ => false,
        }
    }
}

/// The `invalid_input` of a transition whose `to` is not run `id`, then the tenant check.
fn check_transition(tenant: &TenantId, id: &RunId, to: &Run) -> Result<()> {
    if to.id != *id {
        return Err(Error::invalid_input(format!(
            "transition_run: run `{}` given for id `{id}`",
            to.id
        )));
    }
    ensure_same_tenant(tenant, &to.tenant_id)
}

/// The argument checks of `begin_step`: tenant and fence first, then a first attempt.
fn check_begin(tenant: &TenantId, record: &StepRecord, fence: &Fence) -> Result<()> {
    ensure_same_tenant(tenant, &record.tenant_id)?;
    ensure_fence_for(fence, &record.run_id)?;
    if record.state != StepState::Started || record.attempt != 1 {
        return Err(Error::invalid_input(format!(
            "begin_step: step {} of run `{}` must be started, attempt 1",
            record.seq, record.run_id
        )));
    }
    Ok(())
}

/// The argument checks of `finish_step`: the run first, then tenant and fence, then an
/// outcome.
fn check_finish(tenant: &TenantId, record: &StepRecord, run: &Run, fence: &Fence) -> Result<()> {
    if run.id != record.run_id {
        return Err(Error::invalid_input(format!(
            "finish_step: run `{}` given for a step of run `{}`",
            run.id, record.run_id
        )));
    }
    ensure_same_tenant(tenant, &record.tenant_id)?;
    ensure_same_tenant(tenant, &run.tenant_id)?;
    ensure_fence_for(fence, &record.run_id)?;
    if record.state == StepState::Started {
        return Err(Error::invalid_input(format!(
            "finish_step: step {} of run `{}` has no outcome",
            record.seq, record.run_id
        )));
    }
    Ok(())
}

fn step_not_found(run: &RunId, seq: u64) -> Error {
    Error::not_found("step", format!("{run}/{seq}"))
}

/// The error for a fence that is no longer current.
fn stale(fence: &Fence) -> Error {
    Error::conflict(format!("the claim {fence} is no longer held"))
}

fn run_not_found(id: &RunId) -> Error {
    Error::not_found("run", id.as_str())
}

/// A [`Store`](crate::connector::Store) in process memory. Data is lost on exit. Every
/// record is kept under its tenant, so the same id in two tenants names two records.
///
/// ```
/// use krusta_core::connector::{Thread, ThreadStore};
/// use krusta_core::id::{ResourceId, TenantId};
/// use krusta_core::memory::MemoryStore;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> krusta_core::Result<()> {
///     let store = MemoryStore::new();
///     let thread = Thread::new(ResourceId::try_from("user_1")?);
///     store.create_thread(&thread).await?;
///     let local = TenantId::local();
///     assert_eq!(store.get_thread(&local, &thread.id).await?, Some(thread.clone()));
///     let acme = TenantId::try_from("acme")?;
///     assert_eq!(store.get_thread(&acme, &thread.id).await?, None);
///     Ok(())
/// }
/// ```
#[derive(Default)]
pub struct MemoryStore {
    state: Mutex<StoreState>,
}

// Hand-written so that formatting never takes the lock (the same for every
// in-memory backend below).
impl fmt::Debug for MemoryStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryStore").finish_non_exhaustive()
    }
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
        let id = key(&thread.tenant_id, &thread.id);
        if state.threads.contains_key(&id) {
            return Err(Error::conflict(format!(
                "thread `{}` already exists",
                thread.id
            )));
        }
        state.threads.insert(id, thread.clone());
        Ok(())
    }

    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        Ok(lock(&self.state)?.threads.get(&key(tenant, id)).cloned())
    }

    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        let state = lock(&self.state)?;
        let mut threads: Vec<Thread> = state
            .threads
            .values()
            .filter(|t| &t.tenant_id == tenant && &t.resource_id == resource)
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

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        let mut state = lock(&self.state)?;
        let id = key(tenant, id);
        state.threads.remove(&id);
        state.messages.remove(&id);
        Ok(())
    }

    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        let mut state = lock(&self.state)?;
        let id = key(tenant, thread);
        if !state.threads.contains_key(&id) {
            return Err(Error::not_found("thread", thread));
        }
        state
            .messages
            .entry(id)
            .or_default()
            .extend_from_slice(messages);
        Ok(())
    }

    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        let state = lock(&self.state)?;
        let messages = state
            .messages
            .get(&key(tenant, thread))
            .map(Vec::as_slice)
            .unwrap_or_default();
        paginate(messages, page)
    }

    async fn put_resource(&self, resource: &Resource) -> Result<()> {
        let owner = resource.owner_key()?;
        let key = (resource.tenant_id.clone(), owner, resource.id.clone());
        lock(&self.state)?.resources.insert(key, resource.clone());
        Ok(())
    }

    async fn get_resource(
        &self,
        tenant: &TenantId,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        let key = (
            tenant.clone(),
            resource_owner_key(owner).to_owned(),
            id.clone(),
        );
        Ok(lock(&self.state)?.resources.get(&key).cloned())
    }
}

#[async_trait]
impl RunStore for MemoryStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        lock(&self.state)?
            .runs
            .insert(key(&run.tenant_id, &run.id), run.clone());
        Ok(())
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        Ok(lock(&self.state)?.runs.get(&key(tenant, id)).cloned())
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        lock(&self.state)?.put_checkpoint(tenant, checkpoint)
    }

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        let state = lock(&self.state)?;
        Ok(state
            .checkpoints
            .get(&key(tenant, run))
            .and_then(|history| history.last_key_value())
            .map(|(_, checkpoint)| checkpoint.clone()))
    }

    async fn transition_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
    ) -> Result<bool> {
        check_transition(tenant, id, to)?;
        Ok(lock(&self.state)?.transition(tenant, id, from, to))
    }

    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        ensure_same_tenant(tenant, &queued.context.caller.scope.tenant_id)?;
        lock(&self.state)?
            .queued_runs
            .insert(key(tenant, id), queued.clone());
        Ok(())
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        Ok(lock(&self.state)?
            .queued_runs
            .get(&key(tenant, id))
            .cloned())
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        lock(&self.state)?.queued_runs.remove(&key(tenant, id));
        Ok(())
    }

    async fn claim_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ClaimOutcome> {
        let mut state = lock(&self.state)?;
        let run_key = key(tenant, id);
        let run = state.runs.get(&run_key).ok_or_else(|| run_not_found(id))?;
        if run.status().is_terminal() {
            return Ok(ClaimOutcome::Finished);
        }
        let now = Timestamp::now();
        let (generation, takeovers) = match state.claims.get(&run_key) {
            None => (1, 0),
            Some(stored) if stored.released => (stored.claim.generation + 1, 0),
            Some(stored) if now < stored.claim.expires_at => {
                return Ok(ClaimOutcome::Held(stored.claim.clone()));
            }
            Some(stored) => (
                stored.claim.generation + 1,
                stored.claim.takeovers.saturating_add(1),
            ),
        };
        let claim = RunClaim::new(
            tenant.clone(),
            id.clone(),
            owner.clone(),
            generation,
            ttl.expires_at(now),
            takeovers,
        );
        state.claims.insert(
            run_key,
            StoredClaim {
                claim: claim.clone(),
                released: false,
            },
        );
        Ok(ClaimOutcome::Claimed(claim))
    }

    async fn renew_claim(
        &self,
        tenant: &TenantId,
        fence: &Fence,
        ttl: ClaimTtl,
    ) -> Result<RunClaim> {
        let mut state = lock(&self.state)?;
        let run_key = key(tenant, fence.run_id());
        if !state.runs.contains_key(&run_key) {
            return Err(run_not_found(fence.run_id()));
        }
        let stored = match state.claims.get_mut(&run_key) {
            Some(stored) if stored.is_current(fence) => stored,
            _ => return Err(stale(fence)),
        };
        stored.claim.expires_at = ttl.expires_at(Timestamp::now());
        Ok(stored.claim.clone())
    }

    async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        let mut state = lock(&self.state)?;
        if let Some(stored) = state.claims.get_mut(&key(tenant, fence.run_id()))
            && stored.is_current(fence)
        {
            stored.released = true;
            stored.claim.takeovers = 0;
        }
        Ok(())
    }

    async fn put_fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, &checkpoint.run_id)?;
        let mut state = lock(&self.state)?;
        state.ensure_current(tenant, fence)?;
        state.put_checkpoint(tenant, checkpoint)
    }

    async fn transition_fenced_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
        fence: &Fence,
    ) -> Result<bool> {
        check_transition(tenant, id, to)?;
        ensure_fence_for(fence, id)?;
        let mut state = lock(&self.state)?;
        state.ensure_current(tenant, fence)?;
        Ok(state.transition(tenant, id, from, to))
    }

    async fn list_lapsed_claims(
        &self,
        grace: Duration,
        after: Option<&LapsedCursor>,
        limit: u32,
    ) -> Result<Vec<RunClaim>> {
        let grace = lapse_grace(grace)?;
        let state = lock(&self.state)?;
        let now = Timestamp::now().as_millis();
        let mut lapsed: Vec<RunClaim> = state
            .claims
            .iter()
            .filter(|(_, stored)| {
                !stored.released && stored.claim.expires_at.as_millis().saturating_add(grace) <= now
            })
            .filter(|(run_key, _)| {
                state
                    .runs
                    .get(*run_key)
                    .is_some_and(|run| !run.status().is_terminal())
            })
            .map(|(_, stored)| stored.claim.clone())
            .filter(|claim| {
                after.is_none_or(|after| {
                    (claim.expires_at, &claim.tenant_id, &claim.run_id)
                        > (after.expires_at, &after.tenant_id, &after.run_id)
                })
            })
            .collect();
        lapsed.sort_by(|a, b| {
            (a.expires_at, &a.tenant_id, &a.run_id).cmp(&(b.expires_at, &b.tenant_id, &b.run_id))
        });
        lapsed.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        Ok(lapsed)
    }

    async fn hold_lease(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<Option<NamedLease>> {
        let mut state = lock(&self.state)?;
        let now = Timestamp::now();
        if let Some(held) = state.leases.get(name)
            && held.owner != *owner
            && now < held.expires_at
        {
            return Ok(None);
        }
        let lease = NamedLease::new(name.clone(), owner.clone(), ttl.expires_at(now));
        state.leases.insert(name.clone(), lease.clone());
        Ok(Some(lease))
    }

    async fn release_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
        let mut state = lock(&self.state)?;
        if state
            .leases
            .get(name)
            .is_some_and(|held| held.owner == *owner)
        {
            state.leases.remove(name);
        }
        Ok(())
    }

    async fn begin_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        fence: &Fence,
    ) -> Result<()> {
        check_begin(tenant, record, fence)?;
        let mut state = lock(&self.state)?;
        state.ensure_current(tenant, fence)?;
        let journal = state.steps.entry(key(tenant, &record.run_id)).or_default();
        let next = journal.last_key_value().map_or(0, |(seq, _)| seq + 1);
        if record.seq != next {
            return Err(Error::conflict(format!(
                "step seq {} for run `{}`, expected {next}",
                record.seq, record.run_id
            )));
        }
        journal.insert(record.seq, record.clone());
        Ok(())
    }

    async fn retry_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
        expected_attempt: u32,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, run)?;
        let mut state = lock(&self.state)?;
        state.ensure_current(tenant, fence)?;
        let step = state
            .steps
            .get_mut(&key(tenant, run))
            .and_then(|journal| journal.get_mut(&seq))
            .ok_or_else(|| step_not_found(run, seq))?;
        if step.state != StepState::Started || step.attempt != expected_attempt {
            return Err(Error::conflict(format!(
                "step {seq} of run `{run}` is no longer started at attempt {expected_attempt}"
            )));
        }
        step.attempt = expected_attempt.checked_add(1).ok_or_else(|| {
            Error::conflict(format!("step {seq} of run `{run}` has no attempts left"))
        })?;
        step.started_at = Timestamp::now();
        Ok(())
    }

    async fn finish_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        run: &Run,
        fence: &Fence,
    ) -> Result<()> {
        check_finish(tenant, record, run, fence)?;
        let mut state = lock(&self.state)?;
        state.ensure_current(tenant, fence)?;
        let step = state
            .steps
            .get_mut(&key(tenant, &record.run_id))
            .and_then(|journal| journal.get_mut(&record.seq))
            .ok_or_else(|| step_not_found(&record.run_id, record.seq))?;
        if step.state != StepState::Started || step.attempt != record.attempt {
            return Err(Error::conflict(format!(
                "step {} of run `{}` is no longer started at attempt {}",
                record.seq, record.run_id, record.attempt
            )));
        }
        step.state = record.state.clone();
        step.finished_at = record.finished_at;
        step.usage = record.usage;
        state.runs.insert(key(tenant, &run.id), run.clone());
        Ok(())
    }

    async fn get_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
    ) -> Result<Option<StepRecord>> {
        Ok(lock(&self.state)?
            .steps
            .get(&key(tenant, run))
            .and_then(|journal| journal.get(&seq))
            .cloned())
    }

    async fn list_steps(
        &self,
        tenant: &TenantId,
        run: &RunId,
        after: Option<u64>,
        page: &PageRequest,
    ) -> Result<Page<StepRecord>> {
        let state = lock(&self.state)?;
        let steps: Vec<StepRecord> = state
            .steps
            .get(&key(tenant, run))
            .map(|journal| {
                journal
                    .values()
                    .filter(|step| after.is_none_or(|after| step.seq > after))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        paginate(&steps, page)
    }
}

/// A cached value and when it expires.
type CacheEntry = (Vec<u8>, Option<Instant>);

/// A [`Cache`] in process memory, with expiry.
#[derive(Default)]
pub struct MemoryCache {
    entries: Mutex<HashMap<String, CacheEntry>>,
}

impl fmt::Debug for MemoryCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryCache").finish_non_exhaustive()
    }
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

/// One vector index: its settings and records by id.
struct VectorIndex {
    dimensions: usize,
    metric: DistanceMetric,
    records: HashMap<String, VectorRecord>,
}

/// A [`VectorStore`] in process memory, with exact (brute force) search.
#[derive(Default)]
pub struct MemoryVectorStore {
    indexes: Mutex<HashMap<Key<String>, VectorIndex>>,
}

impl fmt::Debug for MemoryVectorStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryVectorStore").finish_non_exhaustive()
    }
}

impl MemoryVectorStore {
    /// An empty vector store.
    pub fn new() -> Self {
        Self::default()
    }
}

fn check_dimensions(index: &str, expected: usize, vector: &[f32]) -> Result<()> {
    if vector.len() == expected {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "index `{index}` has {expected} dimensions, got a vector with {}",
            vector.len()
        )))
    }
}

/// Similarity score, higher is more similar (see the [`VectorStore`] contract).
fn score(metric: DistanceMetric, a: &[f32], b: &[f32]) -> f32 {
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    match metric {
        DistanceMetric::DotProduct => dot,
        DistanceMetric::Cosine => {
            let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
            let denominator = norm(a) * norm(b);
            if denominator == 0.0 {
                0.0
            } else {
                dot / denominator
            }
        }
        DistanceMetric::Euclidean => -a
            .iter()
            .zip(b)
            .map(|(x, y)| (x - y) * (x - y))
            .sum::<f32>()
            .sqrt(),
    }
}

/// Evaluates a [`Filter`] against record metadata.
fn filter_matches(filter: &Filter, metadata: &Map<String, Value>) -> bool {
    match filter {
        Filter::Eq { field, value } => metadata.get(field) == Some(value),
        Filter::In { field, values } => metadata.get(field).is_some_and(|v| values.contains(v)),
        Filter::And { filters } => filters.iter().all(|f| filter_matches(f, metadata)),
        Filter::Or { filters } => filters.iter().any(|f| filter_matches(f, metadata)),
        Filter::Not { filter } => !filter_matches(filter, metadata),
    }
}

#[async_trait]
impl VectorStore for MemoryVectorStore {
    async fn create_index(
        &self,
        tenant: &TenantId,
        index: &str,
        dimensions: usize,
        metric: DistanceMetric,
    ) -> Result<()> {
        let mut indexes = lock(&self.indexes)?;
        let name = (tenant.clone(), index.to_owned());
        match indexes.get(&name) {
            Some(existing) if existing.dimensions == dimensions && existing.metric == metric => {
                Ok(())
            }
            Some(_) => Err(Error::conflict(format!(
                "index `{index}` exists with other settings"
            ))),
            None => {
                indexes.insert(
                    name,
                    VectorIndex {
                        dimensions,
                        metric,
                        records: HashMap::new(),
                    },
                );
                Ok(())
            }
        }
    }

    async fn upsert(&self, tenant: &TenantId, index: &str, records: &[VectorRecord]) -> Result<()> {
        let mut indexes = lock(&self.indexes)?;
        let target = indexes
            .get_mut(&(tenant.clone(), index.to_owned()))
            .ok_or_else(|| Error::not_found("index", index))?;
        for record in records {
            check_dimensions(index, target.dimensions, &record.vector)?;
        }
        for record in records {
            target.records.insert(record.id.clone(), record.clone());
        }
        Ok(())
    }

    async fn query(
        &self,
        tenant: &TenantId,
        index: &str,
        query: &VectorQuery,
    ) -> Result<Vec<VectorMatch>> {
        let indexes = lock(&self.indexes)?;
        let target = indexes
            .get(&(tenant.clone(), index.to_owned()))
            .ok_or_else(|| Error::not_found("index", index))?;
        check_dimensions(index, target.dimensions, &query.vector)?;
        let mut matches: Vec<VectorMatch> = target
            .records
            .values()
            .filter(|r| {
                query
                    .filter
                    .as_ref()
                    .is_none_or(|f| filter_matches(f, &r.metadata))
            })
            .map(|r| VectorMatch {
                id: r.id.clone(),
                score: score(target.metric, &query.vector, &r.vector),
                metadata: r.metadata.clone(),
            })
            .collect();
        matches.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.id.cmp(&b.id)));
        matches.truncate(query.top_k as usize);
        Ok(matches)
    }

    async fn delete(&self, tenant: &TenantId, index: &str, ids: &[String]) -> Result<()> {
        let mut indexes = lock(&self.indexes)?;
        let target = indexes
            .get_mut(&(tenant.clone(), index.to_owned()))
            .ok_or_else(|| Error::not_found("index", index))?;
        for id in ids {
            target.records.remove(id);
        }
        Ok(())
    }
}

/// A [`BlobStore`] in process memory. Files are kept under their tenant.
#[derive(Default)]
pub struct MemoryBlobStore {
    blobs: Mutex<BTreeMap<Key<String>, Blob>>,
}

impl fmt::Debug for MemoryBlobStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryBlobStore").finish_non_exhaustive()
    }
}

impl MemoryBlobStore {
    /// An empty blob store.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl BlobStore for MemoryBlobStore {
    async fn put(
        &self,
        tenant: &TenantId,
        key: &BlobKey,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<BlobMeta> {
        let meta = BlobMeta {
            key: key.clone(),
            size: bytes.len() as u64,
            content_type: content_type.map(str::to_owned),
            updated_at: Timestamp::now(),
        };
        let blob = Blob {
            meta: meta.clone(),
            bytes,
        };
        // The map keys by `String`, not `BlobKey`, so `list` can range over a plain prefix.
        lock(&self.blobs)?.insert((tenant.clone(), key.as_str().to_owned()), blob);
        Ok(meta)
    }

    async fn get(&self, tenant: &TenantId, key: &BlobKey) -> Result<Option<Blob>> {
        Ok(lock(&self.blobs)?
            .get(&(tenant.clone(), key.as_str().to_owned()))
            .cloned())
    }

    async fn delete(&self, tenant: &TenantId, key: &BlobKey) -> Result<()> {
        lock(&self.blobs)?.remove(&(tenant.clone(), key.as_str().to_owned()));
        Ok(())
    }

    async fn list(
        &self,
        tenant: &TenantId,
        prefix: &str,
        page: &PageRequest,
    ) -> Result<Page<BlobMeta>> {
        let blobs = lock(&self.blobs)?;
        // Keys sort by tenant first, so one tenant's files are one contiguous range.
        let metas: Vec<BlobMeta> = blobs
            .range((tenant.clone(), prefix.to_owned())..)
            .take_while(|((owner, key), _)| owner == tenant && key.starts_with(prefix))
            .map(|(_, blob)| blob.meta.clone())
            .collect();
        paginate(&metas, page)
    }
}

/// A job waiting in a [`MemoryQueue`].
struct QueuedJob {
    job: Job,
    /// Not reservable before this instant (`run_at`, nack delay or visibility timeout).
    visible_at: Instant,
    /// Token of the current lease, if reserved.
    token: Option<String>,
}

/// A [`Queue`] in process memory. Jobs are lost on exit.
#[derive(Default)]
pub struct MemoryQueue {
    jobs: Mutex<Vec<QueuedJob>>,
    leases: std::sync::atomic::AtomicU64,
}

impl fmt::Debug for MemoryQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryQueue").finish_non_exhaustive()
    }
}

impl MemoryQueue {
    /// An empty queue.
    pub fn new() -> Self {
        Self::default()
    }
}

/// Converts a wall-clock timestamp into an [`Instant`] for scheduling.
fn instant_at(at: Timestamp) -> Instant {
    let now = Instant::now();
    let delay = at.as_millis().saturating_sub(Timestamp::now().as_millis());
    u64::try_from(delay).map_or(now, |millis| now + Duration::from_millis(millis))
}

/// `now + wait`, or `invalid_input` when the instant cannot be represented.
fn later(now: Instant, wait: Duration) -> Result<Instant> {
    now.checked_add(wait)
        .ok_or_else(|| Error::invalid_input(format!("duration {wait:?} is too large")))
}

fn find_leased<'a>(jobs: &'a mut [QueuedJob], lease: &Lease) -> Result<&'a mut QueuedJob> {
    jobs.iter_mut()
        .find(|q| {
            q.job.id == lease.job.id
                && q.job.queue == lease.job.queue
                && q.token.as_deref() == Some(lease.token.as_str())
        })
        .ok_or_else(|| {
            Error::conflict(format!("lease on job `{}` is no longer held", lease.job.id))
        })
}

#[async_trait]
impl Queue for MemoryQueue {
    async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId> {
        let id = JobId::generate();
        let visible_at = job.run_at.map_or_else(Instant::now, instant_at);
        lock(&self.jobs)?.push(QueuedJob {
            job: Job {
                id: id.clone(),
                queue: queue.to_owned(),
                payload: job.payload,
                attempts: 0,
                enqueued_at: Timestamp::now(),
            },
            visible_at,
            token: None,
        });
        Ok(id)
    }

    async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>> {
        let mut jobs = lock(&self.jobs)?;
        let now = Instant::now();
        let hidden_until = later(now, visibility)?;
        let Some(entry) = jobs
            .iter_mut()
            .find(|q| q.job.queue == queue && q.visible_at <= now)
        else {
            return Ok(None);
        };
        let n = self
            .leases
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let token = format!("lease-{n}");
        entry.job.attempts += 1;
        entry.visible_at = hidden_until;
        entry.token = Some(token.clone());
        Ok(Some(Lease {
            job: entry.job.clone(),
            token,
        }))
    }

    async fn ack(&self, lease: &Lease) -> Result<()> {
        let mut jobs = lock(&self.jobs)?;
        find_leased(&mut jobs, lease)?;
        jobs.retain(|q| q.job.id != lease.job.id);
        Ok(())
    }

    async fn nack(&self, lease: &Lease, delay: Duration) -> Result<()> {
        let visible_at = later(Instant::now(), delay)?;
        let mut jobs = lock(&self.jobs)?;
        let held = find_leased(&mut jobs, lease)?;
        held.token = None;
        held.visible_at = visible_at;
        Ok(())
    }
}

/// An [`AuditSink`] in process memory. Events are lost on exit, so it suits tests and
/// `krusta dev`, not an audit trail that must outlive the process.
///
/// ```
/// use krusta_core::audit::{AuditAction, AccessDecision, AuditEvent, AuditTarget};
/// use krusta_core::connector::AuditSink;
/// use krusta_core::id::{TenantId, UserId};
/// use krusta_core::memory::MemoryAuditSink;
/// use krusta_core::page::PageRequest;
/// use krusta_core::principal::Principal;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// # runtime.block_on(async {
/// let sink = MemoryAuditSink::new();
/// let acme = TenantId::try_from("acme")?;
/// let event = AuditEvent::new(
///     acme.clone(),
///     Principal::User { user_id: UserId::try_from("ana")? },
///     AuditAction::ChangePolicy,
///     AuditTarget::Tenant,
///     AccessDecision::Allow,
/// );
/// sink.record(&event).await?;
/// let page = sink.list(&acme, &PageRequest::first(10)).await?;
/// assert_eq!(page.items, vec![event]);
/// # Ok::<(), krusta_core::Error>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Default)]
pub struct MemoryAuditSink {
    events: Mutex<HashMap<TenantId, Vec<AuditEvent>>>,
}

impl fmt::Debug for MemoryAuditSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryAuditSink").finish_non_exhaustive()
    }
}

impl MemoryAuditSink {
    /// An empty sink.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AuditSink for MemoryAuditSink {
    async fn record(&self, event: &AuditEvent) -> Result<()> {
        event.validate()?;
        lock(&self.events)?
            .entry(event.tenant_id.clone())
            .or_default()
            .push(event.clone());
        Ok(())
    }

    async fn list(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<AuditEvent>> {
        let events = lock(&self.events)?;
        let events = events.get(tenant).map(Vec::as_slice).unwrap_or_default();
        paginate(events, page)
    }
}

// Shared handles are `Send + Sync` (rule 35).
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemoryAuditSink>();
};

#[cfg(test)]
mod tests {
    use super::*;

    /// Tenants sort as one block each, so a listing never leaves its tenant: not with an
    /// empty prefix, and not for a tenant whose id is a prefix of another (`a`, `ab`).
    #[tokio::test]
    async fn blob_listing_stays_in_its_tenant() {
        let store = MemoryBlobStore::new();
        let a = TenantId::try_from("a").unwrap();
        let ab = TenantId::try_from("ab").unwrap();
        for (tenant, key) in [(&a, "x"), (&ab, "x"), (&ab, "y"), (&a, "z")] {
            let key = BlobKey::try_from(key).unwrap();
            store.put(tenant, &key, Vec::new(), None).await.unwrap();
        }
        let keys = |page: Page<BlobMeta>| -> Vec<String> {
            page.items.into_iter().map(|meta| meta.key.into()).collect()
        };
        let all = PageRequest::first(10);
        assert_eq!(keys(store.list(&a, "", &all).await.unwrap()), ["x", "z"]);
        assert_eq!(keys(store.list(&ab, "", &all).await.unwrap()), ["x", "y"]);
        assert_eq!(keys(store.list(&ab, "y", &all).await.unwrap()), ["y"]);
        let none = store.list(&TenantId::local(), "", &all).await.unwrap();
        assert_eq!(none.items, []);
    }

    #[test]
    fn debug_names_the_type_without_contents() {
        assert_eq!(format!("{:?}", MemoryStore::new()), "MemoryStore { .. }");
        assert_eq!(format!("{:?}", MemoryCache::new()), "MemoryCache { .. }");
        assert_eq!(
            format!("{:?}", MemoryVectorStore::new()),
            "MemoryVectorStore { .. }"
        );
        assert_eq!(
            format!("{:?}", MemoryBlobStore::new()),
            "MemoryBlobStore { .. }"
        );
        assert_eq!(format!("{:?}", MemoryQueue::new()), "MemoryQueue { .. }");
    }

    #[test]
    fn debug_does_not_wait_for_the_lock() {
        let store = MemoryStore::new();
        let _held = store.state.lock().expect("lock");
        assert_eq!(format!("{store:?}"), "MemoryStore { .. }");
    }
}
