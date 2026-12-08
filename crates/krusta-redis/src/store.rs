//! [`ThreadStore`] and [`RunStore`] on Redis.

use std::sync::LazyLock;
use std::time::Duration;

use async_trait::async_trait;
use krusta_core::claim::{
    ClaimOutcome, ClaimTtl, Fence, LapsedCursor, NamedLease, RunClaim, ensure_fence_for,
    lapse_grace,
};
use krusta_core::connector::{
    Checkpoint, QueuedRun, Resource, RunStore, Thread, ThreadStore, ensure_same_tenant,
    resource_owner_key,
};
use krusta_core::id::{LeaseName, ResourceId, RunId, TenantId, ThreadId, WorkerId};
use krusta_core::journal::{
    StepRecord, check_begin_step, check_finish_step, no_attempts_left, step_not_found,
    step_not_started, unexpected_step_seq,
};
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::PrincipalKey;
use krusta_core::run::{Run, RunStatus};
use krusta_core::{Error, ErrorCode, Result};
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, RedisResult, Script};

use crate::claims::{
    CLAIM_RUN, HOLD_LEASE, LIST_LAPSED_CLAIMS, PUT_FENCED_CHECKPOINT, RELEASE_CLAIM, RELEASE_LEASE,
    RENEW_CLAIM, TRANSITION_FENCED_RUN, claim_from, lapsed_from, lapsed_member, lease_from,
    terminal,
};
use crate::journal::{BEGIN_STEP, FINISH_STEP, RETRY_STEP};
use crate::{ORDER_DIGITS, decode, encode, journal};

/// Default key prefix of [`RedisStore`].
const DEFAULT_PREFIX: &str = "krusta:";

/// Inserts a thread unless its id exists, indexes it under its resource, and records
/// where it is indexed.
///
/// KEYS: thread, resource index, index entry. ARGV: thread JSON, index member. Returns 1
/// or 0.
static CREATE_THREAD: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('SET', KEYS[1], ARGV[1], 'NX') then
  redis.call('ZADD', KEYS[2], 0, ARGV[2])
  redis.call('HSET', KEYS[3], 'index', KEYS[2], 'member', ARGV[2])
  return 1
end
return 0
",
    )
});

/// Deletes a thread, its messages and its index member, without reading the thread
/// JSON, so a corrupt thread can be deleted too.
///
/// KEYS: thread, messages, index entry. The resource index is read from the index entry,
/// which is why it is not in KEYS.
static DELETE_THREAD: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local entry = redis.call('HMGET', KEYS[3], 'index', 'member')
if entry[1] and entry[2] then
  redis.call('ZREM', entry[1], entry[2])
end
redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
return 1
",
    )
});

/// Appends every message, or none if the thread does not exist.
///
/// KEYS: thread, messages. ARGV: message JSONs. Returns 1, or 0 for a missing thread.
static APPEND_MESSAGES: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('EXISTS', KEYS[1]) == 0 then
  return 0
end
for i = 1, #ARGV, 1000 do
  redis.call('RPUSH', KEYS[2], unpack(ARGV, i, math.min(i + 999, #ARGV)))
end
return 1
",
    )
});

/// Appends a checkpoint only if its seq is the current number of checkpoints.
///
/// KEYS: checkpoints. ARGV: seq, checkpoint JSON. Returns -1 on success, otherwise the
/// expected seq.
static PUT_CHECKPOINT: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local expected = redis.call('LLEN', KEYS[1])
if tonumber(ARGV[1]) ~= expected then
  return expected
end
redis.call('RPUSH', KEYS[1], ARGV[2])
return -1
",
    )
});

/// Replaces a run only if its stored status is the expected one.
///
/// KEYS: run. ARGV: expected status (wire name), new run JSON. Returns 1 when replaced,
/// 0 when the run is missing or has another status, -1 when the stored run has no
/// readable status (corrupt JSON). The status is read with `cjson` inside the script, so
/// the compare and the write are one atomic step.
static TRANSITION_RUN: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local stored = redis.call('GET', KEYS[1])
if not stored then
  return 0
end
local ok, run = pcall(cjson.decode, stored)
if not ok or type(run) ~= 'table' or type(run.status) ~= 'string' then
  return -1
end
if run.status ~= ARGV[1] then
  return 0
end
redis.call('SET', KEYS[1], ARGV[2])
return 1
",
    )
});

/// A [`Store`](krusta_core::connector::Store) on Redis: threads, messages, runs,
/// checkpoints and queued-run records.
///
/// Every key starts with the tenant (RFC 0011): the same id in two tenants names two
/// records, and every method works under one tenant's keys. Key layout, under the store
/// prefix `P` (default `krusta:`) and the tenant `T`:
///
/// | Key | Type | Holds |
/// |---|---|---|
/// | `P t/T/thread:<thread_id>` | string | the thread, as JSON |
/// | `P t/T/messages:<thread_id>` | list | the thread's messages, as JSON, oldest first |
/// | `P t/T/threads:<resource_id>` | sorted set | index of the resource's threads (see below) |
/// | `P t/T/thread_index:<thread_id>` | hash | the thread's index key (`index`) and member (`member`) |
/// | `P t/T/run:<run_id>` | string | the run, as JSON |
/// | `P t/T/checkpoints:<run_id>` | list | the run's checkpoints, as JSON; index = `seq` |
/// | `P t/T/queued_run:<run_id>` | string | the run's [`QueuedRun`] record, as JSON |
/// | `P t/T/resources:<resource_id>` | hash | the [`Resource`]s of that id, as JSON, by owner key (empty for no owner) |
/// | `P t/T/run_claim:<run_id>` | hash | the run's latest claim (RFC 0012): `owner`, `generation`, `expires_at`, `takeovers`, `released` |
/// | `P t/T/run_steps:<run_id>` | hash | the run's journal (RFC 0012): `next`, and `<seq>.kind`, `<seq>.state`, `<seq>.type`, `<seq>.attempt`, `<seq>.started_at`, `<seq>.finished_at`, `<seq>.usage` for each record |
/// | `P run_claims` | sorted set | unreleased claims of every tenant by `expires_at`, as `<tenant>/<run_id>`, for recovery |
/// | `P lease:<name>` | hash | a named lease: `owner`, `expires_at` |
/// | `P store_version` | string | the version of this layout ([`migrate`](Self::migrate)) |
///
/// Neither ids nor tenants hold `/`, so the tenant segment is unambiguous; the fixed `t/`
/// keeps a tenant id from spelling the keys of [`RedisCache`](crate::RedisCache) or
/// [`RedisQueue`](crate::RedisQueue) (`P cache:`, `P queue:`) under a shared prefix.
///
/// Run claims (RFC 0012) and named leases are Lua scripts too: each checks the fence, the
/// expiry or the holder and writes in one atomic step, by the Redis server's clock
/// (`TIME`), so workers' clocks never have to agree. A claim is kept after a release so its
/// generation keeps growing; the `run_claims` index holds only unreleased claims, and the
/// recovery listing skips runs that are gone or finished. The run journal's writes are
/// scripts as well, fenced the same way; `retry_step` starts the new attempt at the
/// server's clock, and `finish_step` writes the step and the run in one step.
///
/// A queued-run record is independent of the run key: writing, replacing or deleting one
/// never touches the other. `transition_run` is a Lua script that compares the stored
/// run's `status` with the expected one and replaces the run in the same step.
///
/// The thread index holds every member with score 0 and sorts by member
/// (lexicographically): a member is `<order>:<thread_id>`, where `<order>` is
/// `created_at` mapped to 16 hex digits so that a *newer* thread sorts *first*. Ties on
/// `created_at` are broken by thread id, ascending, exactly like the in-memory reference.
/// Sorting by member instead of by score also keeps the full `i64` precision of
/// timestamps, which a floating point score would lose.
///
/// Cursors are opaque. For threads a cursor points after the last returned thread, so
/// pages stay consistent when threads are created meanwhile; for messages it is an
/// offset, which is stable because messages are only appended.
#[derive(Clone)]
pub struct RedisStore {
    conn: ConnectionManager,
    prefix: String,
}

// The connection is left out: its state is not useful in logs.
impl std::fmt::Debug for RedisStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisStore")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl RedisStore {
    /// A store on an existing connection.
    pub fn new(conn: ConnectionManager) -> Self {
        Self {
            conn,
            prefix: DEFAULT_PREFIX.to_owned(),
        }
    }

    /// Connects to `url` (see [`crate::connect`]) and runs [`migrate`](Self::migrate) under
    /// the default prefix. A store with another prefix calls `migrate` itself after
    /// [`with_prefix`](Self::with_prefix).
    pub async fn connect(url: &str) -> Result<Self> {
        let store = Self::new(crate::connect(url).await?);
        store.migrate().await?;
        Ok(store)
    }

    /// Brings the keys under the store prefix to the layout of this release, and records
    /// its version in `<prefix>store_version`. Idempotent, and safe to run from several
    /// processes at once; see the [crate docs](crate#migrations).
    ///
    /// [`new`](Self::new) does not call it; [`connect`](Self::connect) does. Fails with
    /// `backend` when an earlier record names a tenant that is not a valid
    /// [`TenantId`], before moving anything, or when the store was written by a newer
    /// release.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate::migrate(&self.conn, &self.prefix).await
    }

    /// Replaces the key prefix (default `krusta:`). A [`RedisCache`](crate::RedisCache)
    /// must not use the same prefix; see the [crate docs](crate#deployment-notes).
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    /// The key `<prefix>t/<tenant>/<kind>:<id>`. Ids and tenants never hold `/`, so a
    /// tenant can never make the key of another tenant.
    fn key(&self, tenant: &TenantId, kind: &str, id: &str) -> String {
        format!("{}t/{tenant}/{kind}:{id}", self.prefix)
    }

    fn thread_key(&self, tenant: &TenantId, id: &ThreadId) -> String {
        self.key(tenant, "thread", id.as_str())
    }

    fn messages_key(&self, tenant: &TenantId, id: &ThreadId) -> String {
        self.key(tenant, "messages", id.as_str())
    }

    fn index_entry_key(&self, tenant: &TenantId, id: &ThreadId) -> String {
        self.key(tenant, "thread_index", id.as_str())
    }

    fn index_key(&self, tenant: &TenantId, resource: &ResourceId) -> String {
        self.key(tenant, "threads", resource.as_str())
    }

    fn claim_key(&self, tenant: &TenantId, run: &RunId) -> String {
        self.key(tenant, "run_claim", run.as_str())
    }

    fn steps_key(&self, tenant: &TenantId, run: &RunId) -> String {
        self.key(tenant, "run_steps", run.as_str())
    }

    /// The index of unreleased claims by expiry, across tenants (RFC 0012 recovery).
    fn lapsed_index_key(&self) -> String {
        format!("{}run_claims", self.prefix)
    }

    fn lease_key(&self, name: &LeaseName) -> String {
        format!("{}lease:{name}", self.prefix)
    }
}

/// The `conflict` of a fence that is no longer current.
fn stale(fence: &Fence) -> Error {
    Error::conflict(format!("the claim {fence} is no longer held"))
}

/// The answer of [`RETRY_STEP`] or [`FINISH_STEP`] for record `seq` at `attempt`.
fn step_written(answer: &str, fence: &Fence, run: &RunId, seq: u64, attempt: u32) -> Result<()> {
    match answer {
        "ok" => Ok(()),
        "stale" => Err(stale(fence)),
        "missing" => Err(step_not_found(run, seq)),
        "conflict" => Err(step_not_started(run, seq, attempt)),
        "exhausted" => Err(no_attempts_left(run, seq)),
        other => Err(Error::new(
            ErrorCode::Backend,
            format!("an unexpected answer `{other}` from a Redis journal script"),
        )),
    }
}

/// The answer of a checkpoint script: -1 on success, otherwise the expected seq.
fn checkpoint_written(expected: i64, checkpoint: &Checkpoint) -> Result<()> {
    if expected < 0 {
        Ok(())
    } else {
        Err(Error::conflict(format!(
            "checkpoint seq {} for run `{}`, expected {expected}",
            checkpoint.seq, checkpoint.run_id
        )))
    }
}

/// The checks of `transition_run` on its arguments.
fn check_transition(tenant: &TenantId, id: &RunId, to: &Run) -> Result<()> {
    if to.id != *id {
        return Err(Error::invalid_input(format!(
            "transition_run: run `{}` given for id `{id}`",
            to.id
        )));
    }
    ensure_same_tenant(tenant, &to.tenant_id)
}

/// The answer of a transition script: 1 replaced, 0 not, -1 unreadable status.
fn transitioned(replaced: i64, id: &RunId) -> Result<bool> {
    match replaced {
        1 => Ok(true),
        0 => Ok(false),
        _ => Err(Error::new(
            ErrorCode::Backend,
            format!("run `{id}` stored in redis has no readable status"),
        )),
    }
}

/// The member of `thread` in its resource index: newest first, then by id.
fn index_member(thread: &Thread) -> String {
    // Map i64 to u64 keeping the order (flip the sign bit), then invert it so that a
    // larger `created_at` gives a smaller member.
    let ordered = thread.created_at.as_millis().cast_unsigned() ^ (1 << 63);
    format!("{:0ORDER_DIGITS$x}:{}", !ordered, thread.id)
}

/// Checks that a thread cursor looks like an index member.
fn check_thread_cursor(cursor: &str) -> Result<()> {
    let valid = cursor.len() > ORDER_DIGITS + 1
        && cursor.as_bytes().get(ORDER_DIGITS) == Some(&b':')
        && cursor
            .get(..ORDER_DIGITS)
            .is_some_and(|order| order.bytes().all(|b| b.is_ascii_hexdigit()));
    if valid {
        Ok(())
    } else {
        Err(Error::invalid_input("invalid cursor"))
    }
}

/// Reads a message offset cursor.
fn parse_offset(cursor: Option<&str>) -> Result<usize> {
    cursor.map_or(Ok(0), |cursor| {
        cursor
            .parse()
            .map_err(|err| Error::invalid_input("invalid cursor").with_source(err))
    })
}

fn to_isize(n: usize) -> Result<isize> {
    isize::try_from(n).map_err(|err| Error::invalid_input("cursor out of range").with_source(err))
}

#[async_trait]
impl ThreadStore for RedisStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let json = encode(thread)?;
        let mut conn = self.conn.clone();
        let created: i64 = CREATE_THREAD
            .key(self.thread_key(&thread.tenant_id, &thread.id))
            .key(self.index_key(&thread.tenant_id, &thread.resource_id))
            .key(self.index_entry_key(&thread.tenant_id, &thread.id))
            .arg(json)
            .arg(index_member(thread))
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        if created == 1 {
            Ok(())
        } else {
            Err(Error::conflict(format!(
                "thread `{}` already exists",
                thread.id
            )))
        }
    }

    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        let mut conn = self.conn.clone();
        let json: Option<String> = conn
            .get(self.thread_key(tenant, id))
            .await
            .map_err(crate::redis_error)?;
        json.map(|json| decode(&json)).transpose()
    }

    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        let start = match &page.cursor {
            Some(cursor) => {
                check_thread_cursor(cursor)?;
                format!("({cursor}")
            }
            None => "-".to_owned(),
        };
        let mut conn = self.conn.clone();
        let members: Vec<String> = redis::cmd("ZRANGE")
            .arg(self.index_key(tenant, resource))
            .arg(start)
            .arg("+")
            .arg("BYLEX")
            .arg("LIMIT")
            .arg(0)
            .arg(page.limit_plus_one())
            .query_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        let (members, mut next_cursor) = page.split_overfetch(members, Clone::clone);
        let members: Vec<(&String, String)> = members
            .iter()
            .filter_map(|member| {
                let id = member.get(ORDER_DIGITS + 1..)?;
                Some((member, self.key(tenant, "thread", id)))
            })
            .collect();
        let mut items = Vec::with_capacity(members.len());
        if !members.is_empty() {
            let keys: Vec<&String> = members.iter().map(|(_, key)| key).collect();
            let found: Vec<Option<String>> = redis::cmd("MGET")
                .arg(&keys)
                .query_async(&mut conn)
                .await
                .map_err(crate::redis_error)?;
            // A thread deleted between ZRANGE and MGET is skipped, and the cursor then
            // follows the last thread returned, never one left out (`Page::next_cursor`).
            let mut last_returned = None;
            for ((member, _), json) in members.iter().zip(found) {
                if let Some(json) = json {
                    items.push(decode(&json)?);
                    last_returned = Some(*member);
                }
            }
            if let (Some(cursor), Some(member)) = (next_cursor.as_mut(), last_returned) {
                member.clone_into(cursor);
            }
        }
        Ok(Page { items, next_cursor })
    }

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        let mut conn = self.conn.clone();
        let _: i64 = DELETE_THREAD
            .key(self.thread_key(tenant, id))
            .key(self.messages_key(tenant, id))
            .key(self.index_entry_key(tenant, id))
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        Ok(())
    }

    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        let jsons = messages
            .iter()
            .map(encode)
            .collect::<Result<Vec<String>>>()?;
        let mut conn = self.conn.clone();
        let appended: i64 = APPEND_MESSAGES
            .key(self.thread_key(tenant, thread))
            .key(self.messages_key(tenant, thread))
            .arg(jsons)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        if appended == 1 {
            Ok(())
        } else {
            Err(Error::not_found("thread", thread))
        }
    }

    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        let start = parse_offset(page.cursor.as_deref())?;
        let limit = page.effective_limit();
        let mut conn = self.conn.clone();
        // One extra item tells whether there is a next page.
        let jsons: Vec<String> = conn
            .lrange(
                self.messages_key(tenant, thread),
                to_isize(start)?,
                to_isize(start.saturating_add(limit))?,
            )
            .await
            .map_err(crate::redis_error)?;
        let (jsons, next_cursor) = page.split_overfetch(jsons, |_| (start + limit).to_string());
        let items = jsons
            .iter()
            .map(|json| decode(json))
            .collect::<Result<Vec<Message>>>()?;
        Ok(Page { items, next_cursor })
    }

    async fn put_resource(&self, resource: &Resource) -> Result<()> {
        let owner_key = resource.owner_key()?;
        let json = encode(resource)?;
        let mut conn = self.conn.clone();
        let result: RedisResult<i64> = conn
            .hset(
                self.key(&resource.tenant_id, "resources", resource.id.as_str()),
                owner_key,
                json,
            )
            .await;
        result.map(|_| ()).map_err(crate::redis_error)
    }

    async fn get_resource(
        &self,
        tenant: &TenantId,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        let mut conn = self.conn.clone();
        let json: Option<String> = conn
            .hget(
                self.key(tenant, "resources", id.as_str()),
                resource_owner_key(owner),
            )
            .await
            .map_err(crate::redis_error)?;
        json.map(|json| decode(&json)).transpose()
    }
}

#[async_trait]
impl RunStore for RedisStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        let json = encode(run)?;
        let mut conn = self.conn.clone();
        let result: RedisResult<()> = conn
            .set(self.key(&run.tenant_id, "run", run.id.as_str()), json)
            .await;
        result.map_err(crate::redis_error)
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        let mut conn = self.conn.clone();
        let json: Option<String> = conn
            .get(self.key(tenant, "run", id.as_str()))
            .await
            .map_err(crate::redis_error)?;
        json.map(|json| decode(&json)).transpose()
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        let json = encode(checkpoint)?;
        let mut conn = self.conn.clone();
        let expected: i64 = PUT_CHECKPOINT
            .key(self.key(tenant, "checkpoints", checkpoint.run_id.as_str()))
            .arg(checkpoint.seq)
            .arg(json)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        checkpoint_written(expected, checkpoint)
    }

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        let mut conn = self.conn.clone();
        let json: Option<String> = conn
            .lindex(self.key(tenant, "checkpoints", run.as_str()), -1)
            .await
            .map_err(crate::redis_error)?;
        json.map(|json| decode(&json)).transpose()
    }

    async fn transition_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
    ) -> Result<bool> {
        check_transition(tenant, id, to)?;
        let json = encode(to)?;
        let mut conn = self.conn.clone();
        let replaced: i64 = TRANSITION_RUN
            .key(self.key(tenant, "run", id.as_str()))
            .arg(from.as_str())
            .arg(json)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        transitioned(replaced, id)
    }

    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        ensure_same_tenant(tenant, &queued.context.caller.scope.tenant_id)?;
        let json = encode(queued)?;
        let mut conn = self.conn.clone();
        let result: RedisResult<()> = conn
            .set(self.key(tenant, "queued_run", id.as_str()), json)
            .await;
        result.map_err(crate::redis_error)
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        let mut conn = self.conn.clone();
        let json: Option<String> = conn
            .get(self.key(tenant, "queued_run", id.as_str()))
            .await
            .map_err(crate::redis_error)?;
        json.map(|json| decode(&json)).transpose()
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        let mut conn = self.conn.clone();
        let result: RedisResult<i64> = conn.del(self.key(tenant, "queued_run", id.as_str())).await;
        result.map(|_| ()).map_err(crate::redis_error)
    }

    async fn claim_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ClaimOutcome> {
        let mut conn = self.conn.clone();
        let reply: Vec<String> = CLAIM_RUN
            .key(self.key(tenant, "run", id.as_str()))
            .key(self.claim_key(tenant, id))
            .key(self.lapsed_index_key())
            .arg(owner.as_str())
            .arg(ttl.as_millis())
            .arg(lapsed_member(tenant, id))
            .arg(&terminal()[..])
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        match reply.split_first() {
            Some((outcome, fields)) => match outcome.as_str() {
                "claimed" => Ok(ClaimOutcome::Claimed(claim_from(tenant, id, fields)?)),
                "held" => Ok(ClaimOutcome::Held(claim_from(tenant, id, fields)?)),
                "finished" => Ok(ClaimOutcome::Finished),
                "missing" => Err(Error::not_found("run", id.as_str())),
                _ => Err(Error::new(
                    ErrorCode::Backend,
                    format!("run `{id}` stored in redis has no readable status"),
                )),
            },
            None => Err(Error::new(
                ErrorCode::Backend,
                "an empty claim reply from Redis",
            )),
        }
    }

    async fn renew_claim(
        &self,
        tenant: &TenantId,
        fence: &Fence,
        ttl: ClaimTtl,
    ) -> Result<RunClaim> {
        let id = fence.run_id();
        let mut conn = self.conn.clone();
        let reply: Vec<String> = RENEW_CLAIM
            .key(self.key(tenant, "run", id.as_str()))
            .key(self.claim_key(tenant, id))
            .key(self.lapsed_index_key())
            .arg(fence.generation())
            .arg(ttl.as_millis())
            .arg(lapsed_member(tenant, id))
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        match reply.split_first() {
            Some((outcome, fields)) if outcome == "renewed" => claim_from(tenant, id, fields),
            Some((outcome, _)) if outcome == "missing" => Err(Error::not_found("run", id.as_str())),
            _ => Err(stale(fence)),
        }
    }

    async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        let id = fence.run_id();
        let mut conn = self.conn.clone();
        let _: i64 = RELEASE_CLAIM
            .key(self.claim_key(tenant, id))
            .key(self.lapsed_index_key())
            .arg(fence.generation())
            .arg(lapsed_member(tenant, id))
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        Ok(())
    }

    async fn put_fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, &checkpoint.run_id)?;
        let json = encode(checkpoint)?;
        let mut conn = self.conn.clone();
        let expected: i64 = PUT_FENCED_CHECKPOINT
            .key(self.claim_key(tenant, &checkpoint.run_id))
            .key(self.key(tenant, "checkpoints", checkpoint.run_id.as_str()))
            .arg(fence.generation())
            .arg(checkpoint.seq)
            .arg(json)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        if expected == -2 {
            return Err(stale(fence));
        }
        checkpoint_written(expected, checkpoint)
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
        let json = encode(to)?;
        let mut conn = self.conn.clone();
        let replaced: i64 = TRANSITION_FENCED_RUN
            .key(self.key(tenant, "run", id.as_str()))
            .key(self.claim_key(tenant, id))
            .arg(fence.generation())
            .arg(from.as_str())
            .arg(json)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        if replaced == -2 {
            return Err(stale(fence));
        }
        transitioned(replaced, id)
    }

    async fn begin_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        fence: &Fence,
    ) -> Result<()> {
        check_begin_step(tenant, record, fence)?;
        let kind = encode(&record.kind)?;
        let (state, state_type) = journal::encode_state(&record.state)?;
        let mut conn = self.conn.clone();
        let answer: String = BEGIN_STEP
            .key(self.claim_key(tenant, &record.run_id))
            .key(self.steps_key(tenant, &record.run_id))
            .arg(fence.generation())
            .arg(record.seq)
            .arg(kind)
            .arg(state)
            .arg(state_type)
            .arg(record.started_at.as_millis())
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        match answer.as_str() {
            "ok" => Ok(()),
            "stale" => Err(stale(fence)),
            expected => match expected.parse() {
                Ok(expected) => Err(unexpected_step_seq(&record.run_id, record.seq, expected)),
                Err(err) => Err(Error::new(
                    ErrorCode::Backend,
                    format!("an unexpected answer `{expected}` from the Redis begin_step script"),
                )
                .with_source(err)),
            },
        }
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
        // No next attempt after `u32::MAX`: the script answers `conflict` once it has
        // found the record started at that attempt.
        let next = expected_attempt
            .checked_add(1)
            .map_or_else(String::new, |next| next.to_string());
        let mut conn = self.conn.clone();
        let answer: String = RETRY_STEP
            .key(self.claim_key(tenant, run))
            .key(self.steps_key(tenant, run))
            .arg(fence.generation())
            .arg(seq)
            .arg(expected_attempt)
            .arg(next)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        step_written(&answer, fence, run, seq, expected_attempt)
    }

    async fn finish_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        run: &Run,
        fence: &Fence,
    ) -> Result<()> {
        check_finish_step(tenant, record, run, fence)?;
        let (state, state_type) = journal::encode_state(&record.state)?;
        let usage = record.usage.as_ref().map(encode).transpose()?;
        let run_json = encode(run)?;
        let mut conn = self.conn.clone();
        let answer: String = FINISH_STEP
            .key(self.claim_key(tenant, &record.run_id))
            .key(self.steps_key(tenant, &record.run_id))
            .key(self.key(tenant, "run", record.run_id.as_str()))
            .arg(fence.generation())
            .arg(record.seq)
            .arg(record.attempt)
            .arg(state)
            .arg(state_type)
            .arg(
                record
                    .finished_at
                    .map_or_else(String::new, |at| at.as_millis().to_string()),
            )
            .arg(usage.unwrap_or_default())
            .arg(run_json)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        step_written(&answer, fence, &record.run_id, record.seq, record.attempt)
    }

    async fn get_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
    ) -> Result<Option<StepRecord>> {
        let mut conn = self.conn.clone();
        let values: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.steps_key(tenant, run))
            .arg(journal::fields(seq).collect::<Vec<_>>())
            .query_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        journal::record(tenant, run, seq, &values)
    }

    async fn list_steps(
        &self,
        tenant: &TenantId,
        run: &RunId,
        after: Option<u64>,
        page: &PageRequest,
    ) -> Result<Page<StepRecord>> {
        let seqs = journal::listed_seqs(after, page)?;
        if seqs.is_empty() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        let mut conn = self.conn.clone();
        let values: Vec<Option<String>> = redis::cmd("HMGET")
            .arg(self.steps_key(tenant, run))
            .arg(
                seqs.iter()
                    .flat_map(|seq| journal::fields(*seq))
                    .collect::<Vec<_>>(),
            )
            .query_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        let records = journal::records(tenant, run, &seqs, &values)?;
        Ok(journal::page_of(page, records))
    }

    async fn list_lapsed_claims(
        &self,
        grace: Duration,
        after: Option<&LapsedCursor>,
        limit: u32,
    ) -> Result<Vec<RunClaim>> {
        let grace = lapse_grace(grace)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let (after_score, after_member) = after.map_or_else(
            || (String::new(), String::new()),
            |after| {
                (
                    after.expires_at.as_millis().to_string(),
                    lapsed_member(&after.tenant_id, &after.run_id),
                )
            },
        );
        let mut conn = self.conn.clone();
        let rows: Vec<Vec<String>> = LIST_LAPSED_CLAIMS
            .key(self.lapsed_index_key())
            .arg(grace)
            .arg(limit)
            .arg(&self.prefix)
            .arg(after_score)
            .arg(after_member)
            .arg(&terminal()[..])
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        rows.iter().map(|row| lapsed_from(row)).collect()
    }

    async fn hold_lease(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<Option<NamedLease>> {
        let mut conn = self.conn.clone();
        let reply: Vec<String> = HOLD_LEASE
            .key(self.lease_key(name))
            .arg(owner.as_str())
            .arg(ttl.as_millis())
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        lease_from(name, owner, &reply)
    }

    async fn release_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
        let mut conn = self.conn.clone();
        let _: i64 = RELEASE_LEASE
            .key(self.lease_key(name))
            .arg(owner.as_str())
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use krusta_core::time::Timestamp;

    use super::*;

    fn thread(millis: i64, id: &str) -> Thread {
        let mut thread = Thread::new(ResourceId::try_from("r").unwrap());
        thread.id = ThreadId::try_from(id).unwrap();
        thread.created_at = Timestamp(millis);
        thread
    }

    #[test]
    fn index_members_sort_newest_first_then_by_id() {
        let threads = [
            thread(i64::MAX, "a"),
            thread(5, "a"),
            thread(5, "b"),
            thread(0, "a"),
            thread(-1, "a"),
            thread(i64::MIN, "a"),
        ];
        let members: Vec<String> = threads.iter().map(index_member).collect();
        let mut sorted = members.clone();
        sorted.sort();
        assert_eq!(members, sorted);
        for member in &members {
            check_thread_cursor(member).unwrap();
        }
    }

    #[test]
    fn index_members_put_the_id_after_the_order_digits() {
        let member = index_member(&thread(5, "thread_1"));
        assert_eq!(member.len(), ORDER_DIGITS + 1 + "thread_1".len());
        assert_eq!(member.get(ORDER_DIGITS + 1..), Some("thread_1"));
        assert_eq!(
            index_member(&thread(0, "a")),
            "7fffffffffffffff:a",
            "the sign bit is flipped, then every bit inverted"
        );
    }

    #[test]
    fn bad_cursors_are_invalid_input() {
        assert!(check_thread_cursor("nope").is_err());
        assert!(parse_offset(Some("x")).is_err());
        assert_eq!(parse_offset(None).unwrap(), 0);
    }
}
