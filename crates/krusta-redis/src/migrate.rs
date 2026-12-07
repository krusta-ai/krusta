//! Versioned migrations of the [`RedisStore`](crate::RedisStore) key layout.
//!
//! The store version lives in the key `<prefix>store_version`. An absent key is version 0,
//! the layout of earlier releases, whose keys had no tenant (`<prefix>thread:<id>`, ...).
//! Version 1 (RFC 0011) puts the tenant first: `<prefix>t/<tenant>/thread:<id>`, ....
//! Version 2 indexes threads per resource *and owner* (RFC 0011):
//! `<prefix>t/<tenant>/threads:<resource_id>/<owner key>` instead of
//! `<prefix>t/<tenant>/threads:<resource_id>`, so `list_threads` reads one owner's threads.
//! A thread whose owner has no key leaves every index, as no listing returns it.
//!
//! The migration to version 1 runs in two passes. The first one reads every record of the
//! earlier layout and checks the tenant it moves to, without writing: an invalid tenant
//! fails the migration before anything moved. The second one moves each record with a
//! Lua script that only moves a record still at its earlier key and still holding the
//! value just read, so the migration is idempotent and two processes can run it at once:
//! whichever moves a record first wins, the other skips it.
//!
//! Each script reads and checks the type of every key it touches before its first write,
//! and none of its writes can fail on the type of a key, so a corrupt key never leaves a
//! record half moved nor blocks later migrations: a thread, run or queued-run key that is
//! not a string moves to `default` as it is, an index entry that is not a hash with both fields counts as
//! no entry, and a resource index that is not a sorted set is left alone. Reading such a
//! key keeps failing with `backend`, as before.

use std::collections::BTreeSet;
use std::sync::LazyLock;

use krusta_core::connector::Thread;
use krusta_core::id::TenantId;
use krusta_core::{Error, ErrorCode, Result};
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Script};
use serde_json::{Map, Value, json};

/// The store version this release writes and reads.
pub(crate) const STORE_VERSION: i64 = 2;

/// The version that put the tenant first in every key.
const TENANT_VERSION: i64 = 1;

/// Key (after the prefix) of the store version.
pub(crate) const VERSION_KEY: &str = "store_version";

/// How many keys one `SCAN` step asks for.
const SCAN_COUNT: usize = 1000;

/// Records the store version unless a higher one is recorded already.
///
/// KEYS: version. ARGV: version.
static SET_VERSION: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local current = tonumber(redis.call('GET', KEYS[1]) or '0') or 0
if current < tonumber(ARGV[1]) then
  redis.call('SET', KEYS[1], ARGV[1])
end
return 1
",
    )
});

/// Reads an earlier record without failing on a key of another type.
///
/// KEYS: record, then optionally the earlier index entry of a thread. Returns the
/// record's type, its value when it is a string, and the index entry's `index` and
/// `member` when the entry is a hash (`false`, a nil reply, for what is absent).
static READ: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local kind = redis.call('TYPE', KEYS[1]).ok
local value = false
if kind == 'string' then
  value = redis.call('GET', KEYS[1])
end
local index, member = false, false
if KEYS[2] and redis.call('TYPE', KEYS[2]).ok == 'hash' then
  local entry = redis.call('HMGET', KEYS[2], 'index', 'member')
  index, member = entry[1], entry[2]
end
return {kind, value, index, member}
",
    )
});

/// Moves a thread of the earlier layout, with its messages and its index member.
///
/// Every read and type check comes before the first write, and no write can fail on the
/// type of a key, so a corrupt key never leaves a thread half moved.
///
/// KEYS: earlier thread, earlier messages, earlier index entry, thread, messages, index
/// entry, then optionally the earlier resource index (to remove the member from) and the
/// resource index (to add it to). ARGV: the earlier thread value as read, the migrated
/// thread value, the index entry's `index` and `member` as read (empty when absent).
/// Returns 1 when moved, 0 when the earlier thread is gone (moved by another process),
/// -1 when a key it would write exists, -2 when the earlier thread or index entry changed
/// since it was read. An earlier resource index that is not a sorted set is left alone,
/// and a resource index that is not a sorted set (or absent) gets no member: reading it
/// fails with `backend` either way, as before.
static MOVE_THREAD: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then
  return 0
end
if kind ~= 'string' or redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return -2
end
local index, member = '', ''
if redis.call('TYPE', KEYS[3]).ok == 'hash' then
  local entry = redis.call('HMGET', KEYS[3], 'index', 'member')
  -- An entry missing either field counts as no entry, as on the Rust side.
  if entry[1] and entry[2] then
    index, member = entry[1], entry[2]
  end
end
if index ~= ARGV[3] or member ~= ARGV[4] then
  return -2
end
if redis.call('EXISTS', KEYS[4], KEYS[5], KEYS[6]) > 0 then
  return -1
end
local remove = KEYS[7] and redis.call('TYPE', KEYS[7]).ok == 'zset'
local add = false
if KEYS[8] then
  local target = redis.call('TYPE', KEYS[8]).ok
  add = target == 'zset' or target == 'none'
end
local messages = redis.call('EXISTS', KEYS[2]) == 1
redis.call('SET', KEYS[4], ARGV[2])
if messages then
  redis.call('RENAME', KEYS[2], KEYS[5])
end
if remove then
  redis.call('ZREM', KEYS[7], ARGV[4])
end
if add then
  redis.call('ZADD', KEYS[8], 0, ARGV[4])
  redis.call('HSET', KEYS[6], 'index', KEYS[8], 'member', ARGV[4])
end
redis.call('DEL', KEYS[1], KEYS[3])
return 1
",
    )
});

/// Moves a thread's index member from its resource index of version 1
/// (`t/T/threads:<resource_id>`) to the index of its resource and owner (version 2), or
/// drops the member and the entry when the owner has no key.
///
/// KEYS: index entry, then the new index (absent when the owner has no key). ARGV: the
/// version 1 index the entry must still name. Returns 1 when moved, 0 when the entry is
/// gone, incomplete or names another index (moved already, so running it twice is safe),
/// -1 when the new index is not a sorted set (left alone: reading it fails with
/// `backend` either way).
static REINDEX_THREAD: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then
  return 0
end
local entry = redis.call('HMGET', KEYS[1], 'index', 'member')
if entry[1] ~= ARGV[1] or not entry[2] then
  return 0
end
if KEYS[2] then
  local target = redis.call('TYPE', KEYS[2]).ok
  if target ~= 'zset' and target ~= 'none' then
    return -1
  end
end
if redis.call('TYPE', entry[1]).ok == 'zset' then
  redis.call('ZREM', entry[1], entry[2])
end
if KEYS[2] then
  redis.call('ZADD', KEYS[2], 0, entry[2])
  redis.call('HSET', KEYS[1], 'index', KEYS[2])
else
  redis.call('DEL', KEYS[1])
end
return 1
",
    )
});

/// Moves a run or a queued-run record of the earlier layout, and the run's checkpoints.
/// Reads and checks every key before the first write, like [`MOVE_THREAD`].
///
/// KEYS: earlier record, record, then optionally earlier checkpoints and checkpoints.
/// ARGV: the earlier value as read, the migrated value. Returns like [`MOVE_THREAD`].
static MOVE_RECORD: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then
  return 0
end
if kind ~= 'string' or redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return -2
end
if redis.call('EXISTS', KEYS[2]) == 1 or (KEYS[4] and redis.call('EXISTS', KEYS[4]) == 1) then
  return -1
end
local list = KEYS[3] and redis.call('EXISTS', KEYS[3]) == 1
redis.call('SET', KEYS[2], ARGV[2])
if list then
  redis.call('RENAME', KEYS[3], KEYS[4])
end
redis.call('DEL', KEYS[1])
return 1
",
    )
});

/// Moves a key of the earlier layout as it is, whatever its type, unless the key it
/// moves to exists: a list whose thread or run is gone (messages, checkpoints), or a
/// thread, run or queued-run key that is not a string. A list whose thread or run still
/// exists in the earlier layout is left for that record's move. `RENAME` works on every
/// type, so a corrupt key moves too, and reading it fails with `backend` as before.
///
/// KEYS: the key, the key it moves to, then optionally the earlier thread or run of a
/// list. ARGV: the type the key had when read, or empty for any type. Returns like
/// [`MOVE_THREAD`].
static MOVE_AS_IS: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' or (KEYS[3] and redis.call('EXISTS', KEYS[3]) == 1) then
  return 0
end
if ARGV[1] ~= '' and kind ~= ARGV[1] then
  return -2
end
if redis.call('EXISTS', KEYS[2]) == 1 then
  return -1
end
redis.call('RENAME', KEYS[1], KEYS[2])
return 1
",
    )
});

/// Brings the store under `prefix` to [`STORE_VERSION`]; see [`RedisStore::migrate`].
///
/// [`RedisStore::migrate`]: crate::RedisStore::migrate
pub(crate) async fn migrate(conn: &ConnectionManager, prefix: &str) -> Result<()> {
    let mut conn = conn.clone();
    let version_key = format!("{prefix}{VERSION_KEY}");
    let Some(current) = version_to_migrate(&mut conn, &version_key, prefix).await? else {
        return Ok(());
    };
    let layout = Layout { prefix };
    if current < TENANT_VERSION {
        let threads = layout.earlier_ids(&mut conn, "thread").await?;
        let runs = layout.earlier_ids(&mut conn, "run").await?;
        let queued = layout.earlier_ids(&mut conn, "queued_run").await?;
        // First pass: every tenant is valid, or nothing moves.
        layout
            .check_tenants(&mut conn, &threads, &runs, &queued)
            .await?;
        // Second pass: move.
        layout.move_all(&mut conn, &threads, &runs, &queued).await?;
    }
    // Version 2. Version 1 above also leaves its threads in the indexes of version 1.
    layout.reindex_threads(&mut conn).await?;
    let _: i64 = SET_VERSION
        .key(version_key)
        .arg(STORE_VERSION)
        .invoke_async(&mut conn)
        .await
        .map_err(crate::redis_error)?;
    Ok(())
}

/// The version of the store under `prefix` when it is earlier than [`STORE_VERSION`], or
/// `None` when it is current. Fails with `backend` when a newer release wrote it, or the
/// recorded version is negative.
async fn version_to_migrate(
    conn: &mut ConnectionManager,
    version_key: &str,
    prefix: &str,
) -> Result<Option<i64>> {
    let version: Option<i64> = conn.get(version_key).await.map_err(crate::redis_error)?;
    match version.unwrap_or(0) {
        STORE_VERSION => Ok(None),
        earlier @ 0..STORE_VERSION => Ok(Some(earlier)),
        newer if newer > STORE_VERSION => Err(Error::new(
            ErrorCode::Backend,
            format!(
                "the redis store under `{prefix}` is at version {newer}, written by a newer \
                 release; this release knows version {STORE_VERSION}"
            ),
        )),
        unknown => Err(Error::new(
            ErrorCode::Backend,
            format!(
                "the redis store under `{prefix}` records version {unknown} in \
                 `{version_key}`, which no release writes; versions start at 0"
            ),
        )),
    }
}

/// Keys of the earlier layout and of the current one under a prefix.
struct Layout<'a> {
    prefix: &'a str,
}

impl Layout<'_> {
    fn earlier(&self, kind: &str, id: &str) -> String {
        format!("{}{kind}:{id}", self.prefix)
    }

    fn current(&self, tenant: &TenantId, kind: &str, id: &str) -> String {
        format!("{}t/{tenant}/{kind}:{id}", self.prefix)
    }

    /// The ids of every key `<prefix><kind>:<id>` of the earlier layout.
    async fn earlier_ids(&self, conn: &mut ConnectionManager, kind: &str) -> Result<Vec<String>> {
        let start = format!("{}{kind}:", self.prefix);
        let pattern = format!("{}*", escape_glob(&start));
        Ok(scan(conn, &pattern)
            .await?
            .iter()
            .filter_map(|key| key.strip_prefix(&start))
            // Ids never hold `/`: such a key is not of the earlier layout.
            .filter(|id| !id.contains('/'))
            .map(str::to_owned)
            .collect())
    }

    /// Moves every thread from its resource index of version 1 to the index of its
    /// resource and owner ([`REINDEX_THREAD`]). A thread that is gone, is not a string or
    /// does not read as a thread keeps its entry as it is: it was never listed in a way
    /// that worked, and still is not.
    async fn reindex_threads(&self, conn: &mut ConnectionManager) -> Result<()> {
        let start = format!("{}t/", self.prefix);
        let pattern = format!("{}*/thread_index:*", escape_glob(&start));
        for key in scan(conn, &pattern).await? {
            let Some((tenant, id)) = key
                .strip_prefix(&start)
                .and_then(|rest| rest.split_once('/'))
                .and_then(|(tenant, rest)| Some((tenant, rest.strip_prefix("thread_index:")?)))
            else {
                continue;
            };
            let Ok(tenant) = TenantId::try_from(tenant) else {
                continue;
            };
            let (_, value, _, _): (String, Option<String>, Option<String>, Option<String>) = READ
                .key(self.current(&tenant, "thread", id))
                .invoke_async(conn)
                .await
                .map_err(crate::redis_error)?;
            let Some(thread) = value.and_then(|value| serde_json::from_str::<Thread>(&value).ok())
            else {
                continue;
            };
            let mut invocation = REINDEX_THREAD.prepare_invoke();
            invocation.key(&key);
            if let Some(owner_key) = thread.owner_key() {
                invocation.key(crate::store::thread_index_key(
                    self.prefix,
                    &tenant,
                    &thread.resource_id,
                    &owner_key,
                ));
            }
            let _: i64 = invocation
                .arg(self.current(&tenant, "threads", thread.resource_id.as_str()))
                .invoke_async(conn)
                .await
                .map_err(crate::redis_error)?;
        }
        Ok(())
    }

    /// Reads every earlier thread, run and queued run and checks the tenant it moves to,
    /// without writing.
    async fn check_tenants(
        &self,
        conn: &mut ConnectionManager,
        threads: &[String],
        runs: &[String],
        queued: &[String],
    ) -> Result<()> {
        type Rewrite = fn(&str) -> (String, String);
        let kinds: [(&str, &[String], Rewrite); 3] = [
            ("thread", threads, migrate_owned),
            ("run", runs, migrate_owned),
            ("queued_run", queued, migrate_queued),
        ];
        for (kind, ids, rewrite) in kinds {
            for id in ids {
                if let Earlier::Value(value) = self.read(conn, kind, id).await?.record {
                    tenant_id(&self.earlier(kind, id), &rewrite(&value).0)?;
                }
            }
        }
        Ok(())
    }

    /// Moves every earlier record, then the messages and checkpoints left without their
    /// thread or run.
    async fn move_all(
        &self,
        conn: &mut ConnectionManager,
        threads: &[String],
        runs: &[String],
        queued: &[String],
    ) -> Result<()> {
        for id in threads {
            self.move_thread(conn, id).await?;
        }
        for id in runs {
            self.move_record(conn, "run", id, Some("checkpoints"))
                .await?;
        }
        for id in queued {
            self.move_record(conn, "queued_run", id, None).await?;
        }
        for (owner, list) in [("thread", "messages"), ("run", "checkpoints")] {
            for id in self.earlier_ids(conn, list).await? {
                let owner = self.earlier(owner, &id);
                self.move_as_is(conn, list, &id, "", Some(owner)).await?;
            }
        }
        Ok(())
    }

    /// An earlier record, and for a thread its index entry, read without failing on keys
    /// of another type.
    async fn read(&self, conn: &mut ConnectionManager, kind: &str, id: &str) -> Result<Read> {
        let mut invocation = READ.key(self.earlier(kind, id));
        if kind == "thread" {
            invocation.key(self.earlier("thread_index", id));
        }
        let (kind, value, index, member): (String, Option<String>, Option<String>, Option<String>) =
            invocation
                .invoke_async(conn)
                .await
                .map_err(crate::redis_error)?;
        let record = match (kind.as_str(), value) {
            ("none", _) => Earlier::Gone,
            ("string", Some(value)) => Earlier::Value(value),
            _ => Earlier::Other(kind),
        };
        Ok(Read {
            record,
            index: index.zip(member),
        })
    }

    async fn move_thread(&self, conn: &mut ConnectionManager, id: &str) -> Result<()> {
        let read = self.read(conn, "thread", id).await?;
        let value = match read.record {
            Earlier::Gone => return Ok(()),
            Earlier::Other(kind) => return self.move_as_is(conn, "thread", id, &kind, None).await,
            Earlier::Value(value) => value,
        };
        let (tenant, migrated) = migrate_owned(&value);
        let tenant = tenant_id(&self.earlier("thread", id), &tenant)?;
        let (index, member) = read.index.unwrap_or_default();
        let mut invocation = MOVE_THREAD.prepare_invoke();
        invocation
            .key(self.earlier("thread", id))
            .key(self.earlier("messages", id))
            .key(self.earlier("thread_index", id))
            .key(self.current(&tenant, "thread", id))
            .key(self.current(&tenant, "messages", id))
            .key(self.current(&tenant, "thread_index", id));
        if !index.is_empty() && !member.is_empty() {
            invocation.key(&index);
            // An entry that points outside the earlier resource indexes gets no new one.
            let earlier = format!("{}threads:", self.prefix);
            if let Some(resource) = index.strip_prefix(&earlier) {
                invocation.key(self.current(&tenant, "threads", resource));
            }
        }
        let moved: i64 = invocation
            .arg(value)
            .arg(migrated)
            .arg(&index)
            .arg(&member)
            .invoke_async(conn)
            .await
            .map_err(crate::redis_error)?;
        check_moved(moved, &self.earlier("thread", id), &tenant)
    }

    async fn move_record(
        &self,
        conn: &mut ConnectionManager,
        kind: &str,
        id: &str,
        list: Option<&str>,
    ) -> Result<()> {
        let value = match self.read(conn, kind, id).await?.record {
            Earlier::Gone => return Ok(()),
            Earlier::Other(found) => return self.move_as_is(conn, kind, id, &found, None).await,
            Earlier::Value(value) => value,
        };
        let (tenant, migrated) = if list.is_some() {
            migrate_owned(&value)
        } else {
            migrate_queued(&value)
        };
        let tenant = tenant_id(&self.earlier(kind, id), &tenant)?;
        let mut invocation = MOVE_RECORD.prepare_invoke();
        invocation
            .key(self.earlier(kind, id))
            .key(self.current(&tenant, kind, id));
        if let Some(list) = list {
            invocation
                .key(self.earlier(list, id))
                .key(self.current(&tenant, list, id));
        }
        let moved: i64 = invocation
            .arg(value)
            .arg(migrated)
            .invoke_async(conn)
            .await
            .map_err(crate::redis_error)?;
        check_moved(moved, &self.earlier(kind, id), &tenant)
    }

    /// Moves the earlier key `<kind>:<id>` of type `found` (any type when empty) to
    /// `default` as it is, unless `owner` exists; see [`MOVE_AS_IS`].
    async fn move_as_is(
        &self,
        conn: &mut ConnectionManager,
        kind: &str,
        id: &str,
        found: &str,
        owner: Option<String>,
    ) -> Result<()> {
        let local = TenantId::local();
        let mut invocation = MOVE_AS_IS.prepare_invoke();
        invocation
            .key(self.earlier(kind, id))
            .key(self.current(&local, kind, id));
        if let Some(owner) = owner {
            invocation.key(owner);
        }
        let moved: i64 = invocation
            .arg(found)
            .invoke_async(conn)
            .await
            .map_err(crate::redis_error)?;
        check_moved(moved, &self.earlier(kind, id), &local)
    }
}

/// An earlier record as [`READ`] found it.
enum Earlier {
    /// The key is gone.
    Gone,
    /// A string: the record's value.
    Value(String),
    /// A key of another type (named), which moves to `default` as it is.
    Other(String),
}

/// What [`Layout::read`] returns.
struct Read {
    record: Earlier,
    /// A thread's earlier index entry (`index`, `member`), when it is a hash with both.
    index: Option<(String, String)>,
}

/// Turns the answer of a move script into a result.
fn check_moved(moved: i64, key: &str, tenant: &TenantId) -> Result<()> {
    match moved {
        0 | 1 => Ok(()),
        -1 => Err(Error::new(
            ErrorCode::Backend,
            format!(
                "cannot migrate `{key}` to tenant `{tenant}`: a record of the same id exists \
                 there already"
            ),
        )),
        _ => Err(Error::new(
            ErrorCode::Backend,
            format!(
                "`{key}` changed during the migration to tenants; stop processes running an \
                 earlier release and migrate again"
            ),
        )),
    }
}

/// Validates the tenant a record of `key` moves to. Earlier releases stored tenants as
/// free-form strings; a record moved to a tenant that [`TenantId`] rejects could never be
/// read, so the migration fails instead, naming the key and the value, for the operator to
/// fix the stored owner and migrate again.
fn tenant_id(key: &str, tenant: &str) -> Result<TenantId> {
    TenantId::try_from(tenant).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!(
                "cannot migrate `{key}` to tenants: `{tenant}`, recorded in an earlier owner or \
                 context, is not a valid tenant id; fix it and migrate again"
            ),
        )
        .with_source(err)
    })
}

/// Every key matching `pattern`, once each (`SCAN` may return a key more than once).
async fn scan(conn: &mut ConnectionManager, pattern: &str) -> Result<BTreeSet<String>> {
    let mut found = BTreeSet::new();
    let mut cursor: u64 = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(pattern)
            .arg("COUNT")
            .arg(SCAN_COUNT)
            .query_async(conn)
            .await
            .map_err(crate::redis_error)?;
        found.extend(keys);
        if next == 0 {
            return Ok(found);
        }
        cursor = next;
    }
}

/// Escapes the glob characters of `SCAN MATCH` in a literal.
fn escape_glob(literal: &str) -> String {
    let mut escaped = String::with_capacity(literal.len());
    for c in literal.chars() {
        if matches!(c, '*' | '?' | '[' | ']' | '\\') {
            escaped.push('\\');
        }
        escaped.push(c);
    }
    escaped
}

/// A tenant read from a stored value: `None` when absent or `null`. A value that is not a
/// string is kept as its JSON text, which [`TenantId`] then rejects.
fn stored_tenant(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::Null => None,
        Value::String(tenant) => Some(tenant.clone()),
        other => Some(other.to_string()),
    }
}

/// A `Principal::User` for an earlier `user_id`, or `None` when there is none.
fn user_principal(user_id: Option<&Value>) -> Option<Value> {
    user_id
        .filter(|id| !id.is_null())
        .map(|id| json!({ "type": "user", "user_id": id }))
}

/// The tenant of a thread or run of the earlier layout, and its value rewritten in the
/// current shape.
///
/// An earlier owner (an object without `type`: `{"user_id"?, "tenant_id"?}`) moves the
/// record to its `tenant_id`, else to the record's `tenant_id`, else to `default`, and
/// becomes `{"type": "user", ...}` when it has a `user_id`, or no owner when it has none.
/// A current owner leaves the record in its `tenant_id`, or `default`. The record gets the
/// `tenant_id` it moves to. A value that is not a JSON object is kept as it is, in
/// `default`, and reading it fails with `backend` as before.
fn migrate_owned(value: &str) -> (String, String) {
    let Ok(Value::Object(mut record)) = serde_json::from_str::<Value>(value) else {
        return (TenantId::local().to_string(), value.to_owned());
    };
    let earlier = record
        .get("owner")
        .and_then(Value::as_object)
        .filter(|owner| !owner.contains_key("type"))
        .cloned();
    let tenant = earlier
        .as_ref()
        .and_then(|owner| stored_tenant(owner.get("tenant_id")))
        .or_else(|| stored_tenant(record.get("tenant_id")))
        .unwrap_or_else(|| TenantId::local().to_string());
    if let Some(owner) = earlier {
        match user_principal(owner.get("user_id")) {
            Some(principal) => record.insert("owner".to_owned(), principal),
            None => record.remove("owner"),
        };
    }
    record.insert("tenant_id".to_owned(), Value::String(tenant.clone()));
    (tenant, Value::Object(record).to_string())
}

/// The tenant of a queued-run record of the earlier layout, and its value rewritten in the
/// current shape.
///
/// A context of an earlier release (`user_id` and `tenant_id` instead of `caller`) moves
/// the record to its `tenant_id`, or `default`, and gets a `caller` with that user and
/// tenant. A current context leaves the record in its caller's tenant, or `default`,
/// unchanged. A value that is not a JSON object is kept as it is, in `default`.
fn migrate_queued(value: &str) -> (String, String) {
    let local = || TenantId::local().to_string();
    let Ok(Value::Object(mut record)) = serde_json::from_str::<Value>(value) else {
        return (local(), value.to_owned());
    };
    let Some(context) = record.get_mut("context").and_then(Value::as_object_mut) else {
        return (local(), value.to_owned());
    };
    let earlier = !context.contains_key("caller")
        && (context.contains_key("user_id") || context.contains_key("tenant_id"));
    if !earlier {
        let tenant = context
            .get("caller")
            .and_then(|caller| caller.get("scope"))
            .and_then(|scope| stored_tenant(scope.get("tenant_id")))
            .unwrap_or_else(local);
        return (tenant, value.to_owned());
    }
    let tenant = stored_tenant(context.get("tenant_id")).unwrap_or_else(local);
    let principal = user_principal(context.get("user_id")).unwrap_or(Value::Null);
    context.remove("user_id");
    context.remove("tenant_id");
    let mut scope = Map::new();
    scope.insert("tenant_id".to_owned(), Value::String(tenant.clone()));
    context.insert(
        "caller".to_owned(),
        json!({ "principal": principal, "scope": scope, "roles": [] }),
    );
    (tenant, Value::Object(record).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn earlier_owners_move_to_their_tenant() {
        let (tenant, value) =
            migrate_owned(r#"{"id":"t","owner":{"user_id":"ana","tenant_id":"acme"}}"#);
        assert_eq!(tenant, "acme");
        let value: Value = serde_json::from_str(&value).unwrap();
        assert_eq!(
            value,
            json!({"id": "t", "tenant_id": "acme", "owner": {"type": "user", "user_id": "ana"}})
        );

        let (tenant, value) = migrate_owned(r#"{"owner":{"tenant_id":"globex"}}"#);
        assert_eq!(tenant, "globex");
        assert_eq!(
            serde_json::from_str::<Value>(&value).unwrap(),
            json!({"tenant_id": "globex"})
        );

        let (tenant, _) = migrate_owned(r#"{"owner":{"user_id":"bia"},"tenant_id":"acme"}"#);
        assert_eq!(tenant, "acme");
        let (tenant, _) = migrate_owned(r#"{"owner":{"type":"user","user_id":"caio"}}"#);
        assert_eq!(tenant, "default");
        let (tenant, _) = migrate_owned(r#"{"owner":{"user_id":"bia","tenant_id":7}}"#);
        assert_eq!(tenant, "7");
    }

    #[test]
    fn values_that_are_not_objects_stay_in_default() {
        for value in ["not json", r#""ana""#, "[1]"] {
            assert_eq!(
                migrate_owned(value),
                ("default".to_owned(), value.to_owned())
            );
            assert_eq!(
                migrate_queued(value),
                ("default".to_owned(), value.to_owned())
            );
        }
    }

    #[test]
    fn earlier_contexts_get_a_caller() {
        let (tenant, value) = migrate_queued(
            r#"{"request":{"messages":[]},"context":{"user_id":"ana","tenant_id":"acme","values":{}}}"#,
        );
        assert_eq!(tenant, "acme");
        assert_eq!(
            serde_json::from_str::<Value>(&value).unwrap(),
            json!({
                "request": {"messages": []},
                "context": {
                    "values": {},
                    "caller": {
                        "principal": {"type": "user", "user_id": "ana"},
                        "scope": {"tenant_id": "acme"},
                        "roles": []
                    }
                }
            })
        );
        let current = r#"{"context":{"caller":{"scope":{"tenant_id":"acme"}}}}"#;
        assert_eq!(
            migrate_queued(current),
            ("acme".to_owned(), current.to_owned())
        );
    }

    #[test]
    fn glob_characters_are_escaped() {
        assert_eq!(escape_glob(r"a*b?[c]\d:"), r"a\*b\?\[c\]\\d:");
    }
}
