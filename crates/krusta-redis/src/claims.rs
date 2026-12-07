//! Run claims and named leases (RFC 0012) of [`RedisStore`](crate::RedisStore).
//!
//! Every operation is one Lua script, so its checks and its writes are one atomic step.
//! Expiry is measured by the Redis server's clock (`TIME`), so workers' clocks never have
//! to agree. Numbers are written with `%d`, never as Lua floats, so they read back as the
//! integers they are.

use std::sync::LazyLock;

use krusta_core::claim::{NamedLease, RunClaim};
use krusta_core::connector::decode_stored;
use krusta_core::id::{RunId, TenantId, WorkerId};
use krusta_core::run::RunStatus;
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use redis::Script;

/// The statuses after which a run is never claimed again. The tests keep it in sync with
/// [`RunStatus::is_terminal`].
pub(crate) const TERMINAL: [RunStatus; 3] = [
    RunStatus::Completed,
    RunStatus::Failed,
    RunStatus::Cancelled,
];

/// Lua: `now` in milliseconds by the server's clock, and `current(key, generation)`,
/// whether the claim at `key` has that generation (a decimal string) and is not released.
const PRELUDE: &str = r"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local function current(key, generation)
  local c = redis.call('HMGET', key, 'generation', 'released')
  return c[1] == generation and c[2] == '0'
end
local function int(n)
  return string.format('%d', n)
end
";

/// A script with the claim helpers of [`PRELUDE`] before `body`.
pub(crate) fn script(body: &str) -> Script {
    Script::new(&format!("{PRELUDE}{body}"))
}

/// Claims a run.
///
/// KEYS: run, claim, lapsed index. ARGV: owner, TTL (ms), index member, then the terminal
/// statuses. Returns `{'missing'}`, `{'corrupt'}`, `{'finished'}`, or `{'held' | 'claimed',
/// owner, generation, expires_at, takeovers}`.
pub(crate) static CLAIM_RUN: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
local stored = redis.call('GET', KEYS[1])
if not stored then
  return {'missing'}
end
local ok, run = pcall(cjson.decode, stored)
if not ok or type(run) ~= 'table' or type(run.status) ~= 'string' then
  return {'corrupt'}
end
for i = 4, #ARGV do
  if run.status == ARGV[i] then
    return {'finished'}
  end
end
local c = redis.call('HMGET', KEYS[2], 'owner', 'generation', 'expires_at', 'takeovers', 'released')
local generation, takeovers
if not c[2] then
  generation, takeovers = 1, 0
elseif c[5] == '1' then
  generation, takeovers = tonumber(c[2]) + 1, 0
elseif now < tonumber(c[3]) then
  return {'held', c[1], c[2], c[3], c[4]}
else
  generation, takeovers = tonumber(c[2]) + 1, tonumber(c[4]) + 1
end
local expires = now + tonumber(ARGV[2])
redis.call('HSET', KEYS[2], 'owner', ARGV[1], 'generation', int(generation),
  'expires_at', int(expires), 'takeovers', int(takeovers), 'released', '0')
redis.call('ZADD', KEYS[3], int(expires), ARGV[3])
return {'claimed', ARGV[1], int(generation), int(expires), int(takeovers)}
",
    )
});

/// Renews a current claim.
///
/// KEYS: run, claim, lapsed index. ARGV: generation, TTL (ms), index member. Returns
/// `{'missing'}` (no run), `{'stale'}`, or `{'renewed', owner, generation, expires_at,
/// takeovers}`.
pub(crate) static RENEW_CLAIM: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
if redis.call('EXISTS', KEYS[1]) == 0 then
  return {'missing'}
end
if not current(KEYS[2], ARGV[1]) then
  return {'stale'}
end
local expires = now + tonumber(ARGV[2])
redis.call('HSET', KEYS[2], 'expires_at', int(expires))
redis.call('ZADD', KEYS[3], int(expires), ARGV[3])
local c = redis.call('HMGET', KEYS[2], 'owner', 'generation', 'expires_at', 'takeovers')
return {'renewed', c[1], c[2], c[3], c[4]}
",
    )
});

/// Releases a current claim; does nothing otherwise. The claim is kept (released) so the
/// generation keeps growing, and leaves the lapsed index.
///
/// KEYS: claim, lapsed index. ARGV: generation, index member.
pub(crate) static RELEASE_CLAIM: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
if current(KEYS[1], ARGV[1]) then
  redis.call('HSET', KEYS[1], 'released', '1', 'takeovers', '0')
  redis.call('ZREM', KEYS[2], ARGV[2])
end
return 1
",
    )
});

/// Appends a checkpoint under a current claim, only if its seq is the next one.
///
/// KEYS: claim, checkpoints. ARGV: generation, seq, checkpoint JSON. Returns -2 for a stale
/// fence, -1 on success, otherwise the expected seq.
pub(crate) static PUT_FENCED_CHECKPOINT: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
if not current(KEYS[1], ARGV[1]) then
  return -2
end
local expected = redis.call('LLEN', KEYS[2])
if tonumber(ARGV[2]) ~= expected then
  return expected
end
redis.call('RPUSH', KEYS[2], ARGV[3])
return -1
",
    )
});

/// Replaces a run under a current claim, only if its stored status is the expected one.
///
/// KEYS: run, claim. ARGV: generation, expected status, new run JSON. Returns -2 for a
/// stale fence, 1 when replaced, 0 when the run is missing or has another status, -1 when
/// the stored run has no readable status.
pub(crate) static TRANSITION_FENCED_RUN: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
if not current(KEYS[2], ARGV[1]) then
  return -2
end
local stored = redis.call('GET', KEYS[1])
if not stored then
  return 0
end
local ok, run = pcall(cjson.decode, stored)
if not ok or type(run) ~= 'table' or type(run.status) ~= 'string' then
  return -1
end
if run.status ~= ARGV[2] then
  return 0
end
redis.call('SET', KEYS[1], ARGV[3])
return 1
",
    )
});

/// Lists lapsed claims, oldest expiry first, then by member: unreleased claims (the
/// members of the lapsed index) that expired `grace` ago or more, of runs that exist and
/// are not terminal. With a cursor, only the members after it: a later expiry, or the same
/// expiry and a later member. A member whose run is gone or terminal leaves the index on
/// the way, so the scan does not grow with finished runs whose worker died before
/// releasing.
///
/// KEYS: lapsed index. ARGV: grace (ms), limit, store prefix, the cursor's expiry and
/// member (both empty without a cursor), then the terminal statuses. Returns
/// `{member, owner, generation, expires_at, takeovers}` for each, where a member is
/// `<tenant>/<run_id>`.
pub(crate) static LIST_LAPSED_CLAIMS: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
local cutoff = int(now - tonumber(ARGV[1]))
local limit = tonumber(ARGV[2])
local after_score = tonumber(ARGV[4])
local after_member = ARGV[5]
-- Byte order, as the index orders members of one score; `<` on strings follows the
-- server's locale.
local function not_after(a, b)
  local n = math.min(#a, #b)
  for k = 1, n do
    local x, y = string.byte(a, k), string.byte(b, k)
    if x ~= y then
      return x < y
    end
  end
  return #a <= #b
end
local min = '-inf'
if after_score then
  min = int(after_score)
end
local out = {}
local offset = 0
while #out < limit do
  local batch = redis.call('ZRANGEBYSCORE', KEYS[1], min, cutoff, 'WITHSCORES', 'LIMIT', offset, 100)
  if #batch == 0 then
    break
  end
  local seen = #batch / 2
  local removed = 0
  for i = 1, #batch, 2 do
    local member = batch[i]
    local score = tonumber(batch[i + 1])
    local slash = string.find(member, '/', 1, true)
    local skipped = after_score and score == after_score and not_after(member, after_member)
    if slash and not skipped then
      local base = ARGV[3] .. 't/' .. string.sub(member, 1, slash - 1) .. '/'
      local id = string.sub(member, slash + 1)
      local stored = redis.call('GET', base .. 'run:' .. id)
      local active = stored ~= false
      if active then
        local ok, run = pcall(cjson.decode, stored)
        if ok and type(run) == 'table' then
          for j = 6, #ARGV do
            if run.status == ARGV[j] then
              active = false
            end
          end
        end
      end
      if not active then
        -- A claim never released of a run gone or finished: nobody recovers it.
        redis.call('ZREM', KEYS[1], member)
        removed = removed + 1
      else
        local c = redis.call('HMGET', base .. 'run_claim:' .. id,
          'owner', 'generation', 'expires_at', 'takeovers', 'released')
        if c[2] and c[5] == '0' then
          table.insert(out, {member, c[1], c[2], c[3], c[4]})
          if #out >= limit then
            break
          end
        end
      end
    end
  end
  offset = offset + seen - removed
end
return out
",
    )
});

/// Takes a named lease when it is free or expired, or keeps it for its holder.
///
/// KEYS: lease. ARGV: owner, TTL (ms). Returns `{}` when another owner holds it, otherwise
/// `{expires_at}`.
pub(crate) static HOLD_LEASE: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
local c = redis.call('HMGET', KEYS[1], 'owner', 'expires_at')
if c[1] and c[1] ~= ARGV[1] and now < tonumber(c[2]) then
  return {}
end
local expires = now + tonumber(ARGV[2])
redis.call('HSET', KEYS[1], 'owner', ARGV[1], 'expires_at', int(expires))
return {int(expires)}
",
    )
});

/// Frees a named lease if `owner` holds it.
///
/// KEYS: lease. ARGV: owner.
pub(crate) static RELEASE_LEASE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
  redis.call('DEL', KEYS[1])
end
return 1
",
    )
});

/// The terminal statuses, as script arguments.
pub(crate) fn terminal() -> [&'static str; 3] {
    TERMINAL.map(RunStatus::as_str)
}

/// The member of a run's claim in the lapsed index: `<tenant>/<run_id>`. Neither holds
/// `/`, so the split is unambiguous.
pub(crate) fn lapsed_member(tenant: &TenantId, run: &RunId) -> String {
    format!("{tenant}/{run}")
}

/// The `backend` error of a claim field read back that does not parse.
fn corrupt(what: &str, run: &RunId) -> Error {
    Error::new(
        ErrorCode::Backend,
        format!("corrupt claim {what} of run `{run}` in Redis"),
    )
}

/// Parses an integer field of a claim or lease.
fn number<T: std::str::FromStr>(value: &str, what: &str, run: &RunId) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    value
        .parse()
        .map_err(|err| corrupt(what, run).with_source(err))
}

/// A claim from the fields `owner, generation, expires_at, takeovers` a script returned.
pub(crate) fn claim_from(tenant: &TenantId, run: &RunId, fields: &[String]) -> Result<RunClaim> {
    let [owner, generation, expires_at, takeovers] = fields else {
        return Err(corrupt("record", run));
    };
    Ok(RunClaim::new(
        tenant.clone(),
        run.clone(),
        decode_stored::<WorkerId>(owner.clone(), "claim owner", "Redis")?,
        number(generation, "generation", run)?,
        Timestamp(number(expires_at, "expiry", run)?),
        number(takeovers, "takeovers", run)?,
    ))
}

/// A lapsed claim from a row of [`LIST_LAPSED_CLAIMS`].
pub(crate) fn lapsed_from(row: &[String]) -> Result<RunClaim> {
    let Some((member, fields)) = row.split_first() else {
        return Err(Error::new(
            ErrorCode::Backend,
            "an empty lapsed claim row from Redis",
        ));
    };
    let (tenant, run) = member.split_once('/').ok_or_else(|| {
        Error::new(
            ErrorCode::Backend,
            format!("corrupt lapsed claim member `{member}` in Redis"),
        )
    })?;
    let tenant = decode_stored::<TenantId>(tenant.to_owned(), "claim tenant", "Redis")?;
    let run = decode_stored::<RunId>(run.to_owned(), "claim run id", "Redis")?;
    claim_from(&tenant, &run, fields)
}

/// The lease `name` held by `owner` until `expires_at`, as [`HOLD_LEASE`] returned it.
pub(crate) fn lease_from(
    name: &krusta_core::id::LeaseName,
    owner: &WorkerId,
    reply: &[String],
) -> Result<Option<NamedLease>> {
    match reply {
        [] => Ok(None),
        [expires_at] => {
            let expires_at = expires_at.parse().map_err(|err| {
                Error::new(
                    ErrorCode::Backend,
                    format!("corrupt expiry of lease `{name}` in Redis"),
                )
                .with_source(err)
            })?;
            Ok(Some(NamedLease::new(
                name.clone(),
                owner.clone(),
                Timestamp(expires_at),
            )))
        }
        _ => Err(Error::new(
            ErrorCode::Backend,
            format!("an unexpected reply for lease `{name}` from Redis"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_statuses_match_is_terminal() {
        let all = [
            RunStatus::Pending,
            RunStatus::Running,
            RunStatus::Suspended,
            RunStatus::Completed,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ];
        for status in all {
            assert_eq!(
                status.is_terminal(),
                TERMINAL.contains(&status),
                "{status:?}"
            );
        }
    }

    #[test]
    fn corrupt_claim_fields_are_backend_errors() {
        let tenant = TenantId::local();
        let run = RunId::generate();
        let owner = WorkerId::generate().to_string();
        let fields = |generation: &str| {
            vec![
                owner.clone(),
                generation.to_owned(),
                "1".to_owned(),
                "0".to_owned(),
            ]
        };
        for bad in [
            fields("x"),
            vec!["not an id".to_owned(), "1".into(), "1".into(), "0".into()],
            vec![],
        ] {
            let err = claim_from(&tenant, &run, &bad).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Backend, "{err}");
        }
        assert!(claim_from(&tenant, &run, &fields("2")).is_ok());
        let err = lapsed_from(&["no slash".to_owned()]).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }
}
