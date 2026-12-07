//! The run journal (RFC 0012) of [`RedisStore`](crate::RedisStore).
//!
//! A run's journal is one hash, `P t/T/run_steps:<run_id>`. Field `next` holds the number
//! of records, and record `seq` is the fields `<seq>.kind`, `<seq>.state` and
//! `<seq>.usage` (JSON), `<seq>.type` (the `type` of the state, for the checks),
//! `<seq>.attempt`, `<seq>.started_at` and `<seq>.finished_at` (decimal). Each write is
//! one Lua script that checks the fence and writes in one atomic step, like the other
//! fenced writes, and sets only the fields the contract names: JSON is never decoded and
//! encoded again in Lua, so a `kind` written by a newer release, or a large number in an
//! output, is kept byte for byte.

use std::sync::LazyLock;

use krusta_core::id::{RunId, TenantId};
use krusta_core::journal::{StepRecord, StepState};
use krusta_core::page::{MessageCursor, Page, PageRequest};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use redis::Script;

use crate::claims::script;
use crate::{decode, encode};

/// The fields of one record, in the order [`fields`] lists them.
const FIELDS: [&str; 7] = [
    "kind",
    "state",
    "attempt",
    "started_at",
    "finished_at",
    "usage",
    "type",
];

/// Lua: `step(seq)`, the `type` and `attempt` of record `seq` of the journal at
/// `KEYS[2]`, `false` when it is missing.
const STEP: &str = r"
local function step(seq)
  local s = redis.call('HMGET', KEYS[2], seq .. '.type', seq .. '.attempt')
  if not s[1] then
    return false
  end
  return s
end
";

/// Writes a `started` record when its `seq` is the run's next one, under a current claim.
///
/// KEYS: claim, journal. ARGV: generation, seq, kind JSON, state JSON, state type,
/// `started_at`. Returns `'stale'`, `'ok'`, or the expected `seq` (a decimal string).
pub(crate) static BEGIN_STEP: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
if not current(KEYS[1], ARGV[1]) then
  return 'stale'
end
local next = redis.call('HGET', KEYS[2], 'next') or '0'
if ARGV[2] ~= next then
  return next
end
local s = ARGV[2]
redis.call('HSET', KEYS[2], s .. '.kind', ARGV[3], s .. '.state', ARGV[4],
  s .. '.type', ARGV[5], s .. '.attempt', '1', s .. '.started_at', ARGV[6],
  'next', int(tonumber(next) + 1))
return 'ok'
",
    )
});

/// Moves a `started` record from the expected attempt to the next one, started at the
/// server's clock, under a current claim.
///
/// KEYS: claim, journal. ARGV: generation, seq, expected attempt, next attempt (empty when
/// there is none). Returns `'stale'`, `'missing'`, `'conflict'`, `'exhausted'` (started at
/// the last attempt) or `'ok'`.
pub(crate) static RETRY_STEP: LazyLock<Script> = LazyLock::new(|| {
    script(&format!(
        r"{STEP}
if not current(KEYS[1], ARGV[1]) then
  return 'stale'
end
local s = step(ARGV[2])
if not s then
  return 'missing'
end
if s[1] ~= 'started' or s[2] ~= ARGV[3] then
  return 'conflict'
end
if ARGV[4] == '' then
  return 'exhausted'
end
redis.call('HSET', KEYS[2], ARGV[2] .. '.attempt', ARGV[4], ARGV[2] .. '.started_at', int(now))
return 'ok'
",
    ))
});

/// Writes the outcome of a `started` record at the given attempt and replaces the run,
/// under a current claim.
///
/// KEYS: claim, journal, run. ARGV: generation, seq, attempt, state JSON, state type,
/// `finished_at` (empty for none), usage JSON (empty for none), run JSON. Returns `'stale'`,
/// `'missing'`, `'conflict'` or `'ok'`.
pub(crate) static FINISH_STEP: LazyLock<Script> = LazyLock::new(|| {
    script(&format!(
        r"{STEP}
if not current(KEYS[1], ARGV[1]) then
  return 'stale'
end
local s = step(ARGV[2])
if not s then
  return 'missing'
end
if s[1] ~= 'started' or s[2] ~= ARGV[3] then
  return 'conflict'
end
local p = ARGV[2] .. '.'
redis.call('HSET', KEYS[2], p .. 'state', ARGV[4], p .. 'type', ARGV[5])
for i, field in ipairs({{'finished_at', 'usage'}}) do
  if ARGV[5 + i] == '' then
    redis.call('HDEL', KEYS[2], p .. field)
  else
    redis.call('HSET', KEYS[2], p .. field, ARGV[5 + i])
  end
end
redis.call('SET', KEYS[3], ARGV[8])
return 'ok'
",
    ))
});

/// The `type` of `state` as stored in JSON, compared by the scripts.
pub(crate) fn state_type(state: &StepState) -> Result<String> {
    let value = serde_json::to_value(state).map_err(|err| {
        Error::internal(format!("cannot serialize a step state: {err}")).with_source(err)
    })?;
    value
        .get("type")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| Error::internal("a step state without a type"))
}

/// The JSON of `state` and its `type`.
pub(crate) fn encode_state(state: &StepState) -> Result<(String, String)> {
    Ok((encode(state)?, state_type(state)?))
}

/// The fields of record `seq`, in the order of [`FIELDS`].
pub(crate) fn fields(seq: u64) -> impl Iterator<Item = String> {
    FIELDS.iter().map(move |field| format!("{seq}.{field}"))
}

/// The `seq`s `list_steps` reads for `after` and `page`: from the first one after both,
/// one more than the page holds, so [`PageRequest::split_overfetch`] knows whether a next
/// page exists. Empty past the largest `seq`.
pub(crate) fn listed_seqs(after: Option<u64>, page: &PageRequest) -> Result<Vec<u64>> {
    let cursor = page
        .cursor
        .as_deref()
        .map(MessageCursor::try_from)
        .transpose()?
        .map(|MessageCursor(seq)| u64::try_from(seq).ok());
    // A negative cursor lists from the start, like `after: None`.
    let from = [after, cursor.flatten()]
        .into_iter()
        .flatten()
        .max()
        .map_or(Some(0), |last| last.checked_add(1));
    let Some(from) = from else {
        return Ok(Vec::new());
    };
    let count = u64::try_from(page.effective_limit())
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    Ok((from..from.saturating_add(count)).collect())
}

/// The records of `run` at `seqs`, read with [`fields`] for each (7 values a record), up
/// to the first missing one.
pub(crate) fn records(
    tenant: &TenantId,
    run: &RunId,
    seqs: &[u64],
    values: &[Option<String>],
) -> Result<Vec<StepRecord>> {
    seqs.iter()
        .zip(values.chunks(FIELDS.len()))
        .map_while(|(seq, values)| record(tenant, run, *seq, values).transpose())
        .collect()
}

/// Page `page` of `records`, read for [`listed_seqs`].
pub(crate) fn page_of(page: &PageRequest, records: Vec<StepRecord>) -> Page<StepRecord> {
    let (items, next_cursor) = page.split_overfetch(records, |record| {
        // A cursor is a decimal `seq`; a `seq` above `i64::MAX` ends the listing.
        MessageCursor(i64::try_from(record.seq).unwrap_or(i64::MAX)).to_string()
    });
    Page { items, next_cursor }
}

/// Record `seq` from its [`FIELDS`]; `None` when it is missing.
pub(crate) fn record(
    tenant: &TenantId,
    run: &RunId,
    seq: u64,
    values: &[Option<String>],
) -> Result<Option<StepRecord>> {
    let [
        Some(kind),
        Some(state),
        Some(attempt),
        Some(started_at),
        finished_at,
        usage,
        _,
    ] = values
    else {
        return if values.iter().all(Option::is_none) {
            Ok(None)
        } else {
            Err(corrupt(run, seq, "an incomplete record"))
        };
    };
    let mut record = StepRecord::started(
        tenant.clone(),
        run.clone(),
        seq,
        decode(kind)?,
        Timestamp(number(run, seq, started_at)?),
    );
    record.state = decode(state)?;
    record.attempt = number(run, seq, attempt)?;
    record.finished_at = finished_at
        .as_deref()
        .map(|at| number(run, seq, at).map(Timestamp))
        .transpose()?;
    record.usage = usage.as_deref().map(decode).transpose()?;
    Ok(Some(record))
}

/// A number field of record `seq`; `backend` when it does not parse.
fn number<T: std::str::FromStr>(run: &RunId, seq: u64, value: &str) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    value
        .parse()
        .map_err(|err| corrupt(run, seq, &format!("the number `{value}`")).with_source(err))
}

fn corrupt(run: &RunId, seq: u64, what: &str) -> Error {
    Error::new(
        ErrorCode::Backend,
        format!("corrupt step {seq} of run `{run}` in Redis: {what}"),
    )
}

#[cfg(test)]
mod tests {
    use krusta_core::journal::StepKind;

    use super::*;

    fn values(fields: [Option<&str>; 7]) -> Vec<Option<String>> {
        fields.map(|field| field.map(str::to_owned)).to_vec()
    }

    #[test]
    fn a_missing_record_is_none_and_a_corrupt_one_is_a_backend_error() {
        let (tenant, run) = (TenantId::local(), RunId::generate());
        let kind = r#"{"type":"model_call","model":"m"}"#;
        let started = r#"{"type":"started"}"#;
        assert_eq!(record(&tenant, &run, 0, &values([None; 7])).unwrap(), None);
        let good = values([
            Some(kind),
            Some(started),
            Some("1"),
            Some("5"),
            None,
            None,
            None,
        ]);
        let read = record(&tenant, &run, 0, &good).unwrap().unwrap();
        assert_eq!(read.kind, StepKind::ModelCall { model: "m".into() });
        assert_eq!((read.attempt, read.started_at), (1, Timestamp(5)));
        for bad in [
            [
                Some("not json"),
                Some(started),
                Some("1"),
                Some("5"),
                None,
                None,
                None,
            ],
            [
                Some(kind),
                Some(started),
                Some("x"),
                Some("5"),
                None,
                None,
                None,
            ],
            [Some(kind), None, Some("1"), Some("5"), None, None, None],
            [
                Some(kind),
                Some(started),
                Some("1"),
                Some("5"),
                Some("later"),
                None,
                None,
            ],
            [
                Some(kind),
                Some(started),
                Some("1"),
                Some("5"),
                None,
                Some("[]"),
                None,
            ],
            [
                None,
                Some(started),
                Some("1"),
                Some("5"),
                None,
                None,
                Some("started"),
            ],
        ] {
            let err = record(&tenant, &run, 0, &values(bad)).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Backend, "{bad:?}: {err}");
        }
    }

    #[test]
    fn listed_seqs_start_after_the_cursor_and_after() {
        let page = |cursor: Option<&str>| PageRequest {
            cursor: cursor.map(str::to_owned),
            ..PageRequest::first(2)
        };
        assert_eq!(listed_seqs(None, &page(None)).unwrap(), [0, 1, 2]);
        assert_eq!(listed_seqs(Some(4), &page(Some("1"))).unwrap(), [5, 6, 7]);
        assert_eq!(listed_seqs(Some(1), &page(Some("4"))).unwrap(), [5, 6, 7]);
        assert_eq!(listed_seqs(None, &page(Some("-3"))).unwrap(), [0, 1, 2]);
        assert_eq!(
            listed_seqs(Some(u64::MAX), &page(None)).unwrap(),
            Vec::<u64>::new()
        );
        assert_eq!(
            listed_seqs(None, &page(Some("x"))).unwrap_err().code(),
            ErrorCode::InvalidInput
        );
    }

    #[test]
    fn state_types_are_the_serde_tags() {
        assert_eq!(state_type(&StepState::Started).unwrap(), "started");
        assert_eq!(state_type(&StepState::Cancelled).unwrap(), "cancelled");
    }
}
