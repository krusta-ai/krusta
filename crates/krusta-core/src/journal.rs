//! The run journal: one record per effect of a run (RFC 0012).
//!
//! A run alternates between code (the agent loop, a workflow step) and effects (a model
//! call, a tool call, a wait). Only effects are journaled. Before an effect starts, the
//! engine writes a [`StepRecord`] in state [`StepState::Started`]; when it ends, the record
//! gets its outcome. A run that resumes reads the journal and returns the stored outcome
//! of every finished effect instead of running it again, so a finished model call is not
//! paid twice and a finished tool call does not change the world twice.
//!
//! Stores keep the journal through the journal methods of
//! [`RunStore`](crate::connector::RunStore); [`check_begin_step`] and
//! [`check_finish_step`] are the argument checks every backend runs first.

use std::fmt;
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::claim::{Fence, ensure_fence_for};
use crate::connector::ensure_same_tenant;
use crate::error::{Error, ErrorBody, Result};
use crate::id::{RunId, SignalName, TenantId, ToolCallId, ToolName};
use crate::message::BlobRef;
use crate::page::MessageCursor;
use crate::run::{Run, Usage};
use crate::time::Timestamp;
use crate::tool::ToolEffect;

/// One effect of a run. Keyed by `(tenant_id, run_id, seq)`.
///
/// A store-only record, not a wire type of the HTTP API, so `cargo xtask schema` does not
/// export it; so are the types it holds ([`StepKind`], [`StepState`], [`Payload`],
/// [`WaitKind`] and [`OnWaitTimeout`]). Stores keep it as JSON or columns and read records
/// of earlier releases, so it keeps the wire rules anyway: a field added later needs
/// `#[serde(default)]`, and those enums read a variant of a newer release as `unknown`.
///
/// ```
/// use krusta_core::id::{RunId, TenantId};
/// use krusta_core::journal::{StepKind, StepRecord, StepState};
/// use krusta_core::time::Timestamp;
///
/// let record = StepRecord::started(
///     TenantId::local(),
///     RunId::generate(),
///     0,
///     StepKind::ModelCall { model: "claude-sonnet-5-5".into() },
///     Timestamp::now(),
/// );
/// assert_eq!(record.attempt, 1);
/// assert_eq!(record.state, StepState::Started);
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct StepRecord {
    /// Tenant the run belongs to.
    pub tenant_id: TenantId,
    /// Run the effect belongs to.
    pub run_id: RunId,
    /// Position in the run, from 0, without gaps.
    pub seq: u64,
    /// What the effect is.
    pub kind: StepKind,
    /// Where the effect is: started, or its outcome.
    pub state: StepState,
    /// 1 for the first attempt; each retry of a record left `started` adds one.
    pub attempt: u32,
    /// When the current attempt started.
    pub started_at: Timestamp,
    /// When the effect finished, once it has an outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    /// Tokens the effect used (model calls), written with the outcome.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

impl StepRecord {
    /// A record for the first attempt of an effect, in state [`StepState::Started`].
    #[must_use]
    pub const fn started(
        tenant_id: TenantId,
        run_id: RunId,
        seq: u64,
        kind: StepKind,
        started_at: Timestamp,
    ) -> Self {
        Self {
            tenant_id,
            run_id,
            seq,
            kind,
            state: StepState::Started,
            attempt: 1,
            started_at,
            finished_at: None,
            usage: None,
        }
    }
}

/// What an effect is.
///
/// A record read back with `kind` `unknown` was written by a newer version: the engine
/// fails the run with `backend` instead of guessing how to replay it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepKind {
    /// One call to a model provider, retries included. Its answer is the step's output.
    ModelCall {
        /// Id of the model called. Not compared on replay: a deploy may change it.
        model: String,
    },
    /// One tool call, with the arguments it runs with (after rewrites and edits).
    ToolCall {
        /// Id of the call.
        call_id: ToolCallId,
        /// Tool called.
        name: ToolName,
        /// The final arguments.
        arguments: Payload,
        /// Hash of the final arguments, compared on replay.
        arguments_hash: ArgumentsHash,
        /// The tool's effect when the call started; decides what a resume does with a
        /// record left `started`.
        effect: ToolEffect,
    },
    /// A durable wait.
    Wait {
        /// What the run waits for.
        wait: WaitKind,
        /// When the wait times out, if it does.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline: Option<Timestamp>,
        /// What happens at the deadline.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        on_timeout: Option<OnWaitTimeout>,
    },
    /// A kind written by a newer version.
    #[serde(other)]
    Unknown,
}

/// Where an effect is: started, or its outcome.
///
/// A record read back with `state` `unknown` was written by a newer version: the engine
/// fails the run with `backend` instead of guessing how to replay it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepState {
    /// Running, or the worker stopped before the outcome was written.
    Started,
    /// Finished. A replay returns `output` instead of running the effect.
    Completed {
        /// The model's answer, the tool's result, or the wait's answer.
        output: Payload,
    },
    /// The effect's final error. Replayed as the same error.
    Failed {
        /// The error.
        error: ErrorBody,
    },
    /// The run was cancelled while the effect ran.
    Cancelled,
    /// A state written by a newer version.
    #[serde(other)]
    Unknown,
}

/// A value stored inline or, above a size threshold, in the tenant's `BlobStore`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Payload {
    /// The value itself.
    Inline {
        /// The value.
        value: Value,
    },
    /// A reference to the value, stored as JSON in a blob.
    Blob {
        /// The blob.
        blob: BlobRef,
    },
    /// A form written by a newer version.
    #[serde(other)]
    Unknown,
}

/// What a durable wait waits for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaitKind {
    /// A person's decision on tool calls that need approval.
    ToolApproval {
        /// The calls that wait, in call order.
        call_ids: Vec<ToolCallId>,
    },
    /// A point in time.
    Sleep {
        /// When the run wakes up.
        until: Timestamp,
    },
    /// A named external event.
    Signal {
        /// The event's name.
        name: SignalName,
    },
    /// A kind written by a newer version.
    #[serde(other)]
    Unknown,
}

/// What happens when a wait reaches its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnWaitTimeout {
    /// Approvals: decline every pending call; the model sees the reason.
    Decline,
    /// Fail the run with `timeout`.
    Fail,
    /// A value written by a newer version. Read as `fail`.
    #[serde(other)]
    Unknown,
}

/// How long a kind of wait may last. A setting of the agent or workflow, not a wire type:
/// the engine turns it into the record's `deadline` and `on_timeout`.
///
/// ```
/// use std::time::Duration;
/// use krusta_core::journal::{OnWaitTimeout, WaitPolicy};
///
/// let policy = WaitPolicy::new(Some(Duration::from_secs(3600)), OnWaitTimeout::Decline)?;
/// assert_eq!(policy.timeout, Some(Duration::from_secs(3600)));
/// assert!(WaitPolicy::new(Some(Duration::ZERO), OnWaitTimeout::Fail).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct WaitPolicy {
    /// How long the wait may last; `None` waits until answered.
    pub timeout: Option<Duration>,
    /// What happens when it times out.
    pub on_timeout: OnWaitTimeout,
}

impl WaitPolicy {
    /// A policy. Fails with `invalid_input` for a zero timeout, which would time out
    /// before anyone could answer.
    pub fn new(timeout: Option<Duration>, on_timeout: OnWaitTimeout) -> Result<Self> {
        if timeout.is_some_and(|timeout| timeout.is_zero()) {
            return Err(Error::invalid_input(
                "a wait timeout must be greater than zero; use `None` to wait until answered",
            ));
        }
        Ok(Self {
            timeout,
            on_timeout,
        })
    }

    /// Waits until answered.
    #[must_use]
    pub const fn until_answered() -> Self {
        Self {
            timeout: None,
            on_timeout: OnWaitTimeout::Fail,
        }
    }
}

/// `sha256:<64 hex>` of a tool call's arguments in canonical JSON (RFC 8785, except that
/// integers that fit a 64-bit integer are written exactly instead of rounded to a double),
/// so the same arguments hash the same whatever the order of their keys. Compared on replay to check
/// that a recorded call is the one the code makes again.
///
/// Built from a value with [`ArgumentsHash::of`]. Parsing checks the format only; a store
/// that reads back a bad value reports it as `backend`.
///
/// ```
/// use krusta_core::journal::ArgumentsHash;
/// use serde_json::json;
///
/// let a = ArgumentsHash::of(&json!({"city": "Recife", "days": 3}));
/// let b = ArgumentsHash::of(&json!({"days": 3, "city": "Recife"}));
/// assert_eq!(a, b);
/// assert!(a.as_str().starts_with("sha256:"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ArgumentsHash(String);

/// Prefix of an [`ArgumentsHash`].
const SHA256_PREFIX: &str = "sha256:";

impl ArgumentsHash {
    /// The hash of `arguments`.
    #[must_use]
    pub fn of(arguments: &Value) -> Self {
        Self(canonical_sha256(arguments))
    }

    /// The hash as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ArgumentsHash {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        if is_sha256_hash(&value) {
            Ok(Self(value))
        } else {
            Err(Error::invalid_input(
                "an arguments hash must be `sha256:` followed by 64 lowercase hex digits",
            ))
        }
    }
}

impl From<ArgumentsHash> for String {
    fn from(hash: ArgumentsHash) -> String {
        hash.0
    }
}

impl fmt::Display for ArgumentsHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl JsonSchema for ArgumentsHash {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "ArgumentsHash".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^sha256:[0-9a-f]{64}$",
            "description": "SHA-256 of the canonical JSON (RFC 8785, with 64-bit integers written exactly) of a tool call's arguments."
        })
    }
}

/// `sha256:` and the lowercase hex SHA-256 of `value` in canonical JSON.
pub(crate) fn canonical_sha256(value: &Value) -> String {
    let mut canonical = String::new();
    write_canonical(value, &mut canonical);
    format!("{SHA256_PREFIX}{}", sha256_hex(canonical.as_bytes()))
}

/// Whether `value` is `sha256:` followed by 64 lowercase hex digits.
pub(crate) fn is_sha256_hash(value: &str) -> bool {
    value.strip_prefix(SHA256_PREFIX).is_some_and(|hex| {
        hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// Lowercase hex of the SHA-256 of `bytes`.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    hex(&Sha256::digest(bytes))
}

/// Lowercase hex of `bytes`.
pub(crate) fn hex(bytes: &[u8]) -> String {
    use fmt::Write as _;
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // Writing to a `String` never fails.
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Writes `value` as canonical JSON (RFC 8785): object keys sorted by their UTF-16 code
/// units, no whitespace, strings escaped as JSON requires and nothing more, and numbers
/// written as ECMAScript does. Integers that fit `i64` or `u64` are written exactly, also
/// beyond 2^53 where RFC 8785 would round them, so two different integers never share a
/// hash.
fn write_canonical(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(number) => write_number(number, out),
        Value::String(s) => write_string(s, out),
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (i, (key, item)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_string(key, out);
                out.push(':');
                write_canonical(item, out);
            }
            out.push('}');
        }
    }
}

fn write_string(s: &str, out: &mut String) {
    // serde_json escapes exactly what RFC 8785 asks: `"`, `\` and control characters,
    // with the short forms where they exist and lowercase `\u00xx` otherwise.
    match serde_json::to_string(s) {
        Ok(json) => out.push_str(&json),
        // Serializing a `&str` cannot fail.
        Err(_) => out.push_str("\"\""),
    }
}

fn write_number(number: &serde_json::Number, out: &mut String) {
    use fmt::Write as _;
    if let Some(i) = number.as_i64() {
        let _ = write!(out, "{i}");
    } else if let Some(u) = number.as_u64() {
        let _ = write!(out, "{u}");
    } else if let Some(f) = number.as_f64() {
        write_es_number(f, out);
    } else {
        // Only with serde_json's `arbitrary_precision`, which any crate of a build can turn
        // on: a number no Rust type holds is written as the text serde_json keeps for it
        // (`1e400` as `1e+400`), so it still changes the hash instead of vanishing from it.
        // Equal values spelled differently (`10e399`) hash differently.
        out.push_str(&number.to_string());
    }
}

/// Writes a finite `f64` as ECMAScript's `Number.prototype.toString` does.
fn write_es_number(f: f64, out: &mut String) {
    use fmt::Write as _;
    if f == 0.0 {
        out.push('0');
        return;
    }
    if f < 0.0 {
        out.push('-');
    }
    // serde_json writes floats with ryu: the shortest digits that round-trip, with ties
    // broken to even as ECMAScript does (Rust's `{:e}` breaks them upward). Only the
    // digits and the exponent are taken from it; the layout below is ECMAScript's.
    let formatted = serde_json::Number::from_f64(f.abs())
        .map(|number| number.to_string())
        .unwrap_or_default();
    let (mantissa, exponent) = formatted
        .split_once(['e', 'E'])
        .unwrap_or((&formatted, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{int}{frac}");
    let leading_zeros = all.len() - all.trim_start_matches('0').len();
    let digits = all.trim_start_matches('0').trim_end_matches('0');
    let k = i32::try_from(digits.len()).unwrap_or(i32::MAX);
    // The value is 0.<digits> * 10^n.
    let n = exponent + i32::try_from(int.len()).unwrap_or(0)
        - i32::try_from(leading_zeros).unwrap_or(0);
    if k <= n && n <= 21 {
        out.push_str(digits);
        out.extend(std::iter::repeat_n(
            '0',
            usize::try_from(n - k).unwrap_or(0),
        ));
    } else if 0 < n && n <= 21 {
        let split = usize::try_from(n).unwrap_or(0);
        out.push_str(&digits[..split]);
        out.push('.');
        out.push_str(&digits[split..]);
    } else if -6 < n && n <= 0 {
        out.push_str("0.");
        out.extend(std::iter::repeat_n('0', usize::try_from(-n).unwrap_or(0)));
        out.push_str(digits);
    } else {
        let (first, rest) = digits.split_at(1);
        out.push_str(first);
        if !rest.is_empty() {
            out.push('.');
            out.push_str(rest);
        }
        out.push('e');
        out.push(if n - 1 < 0 { '-' } else { '+' });
        let _ = write!(out, "{}", (n - 1).abs());
    }
}

/// The argument checks of [`RunStore::begin_step`](crate::connector::RunStore::begin_step),
/// before anything is read: `internal` when `record` is of another tenant than `tenant` or
/// `fence` of another run, then `invalid_input` unless `record` is `started` at attempt 1,
/// without the fields of an outcome (`finished_at`, `usage`), and of a kind this version
/// knows (no `unknown` kind, payload or wait).
///
/// # Errors
///
/// As above.
///
/// ```
/// use krusta_core::ErrorCode;
/// use krusta_core::claim::Fence;
/// use krusta_core::id::{RunId, TenantId};
/// use krusta_core::journal::{StepKind, StepRecord, check_begin_step};
/// use krusta_core::time::Timestamp;
///
/// let run = RunId::generate();
/// let fence = Fence::new(run.clone(), 1);
/// let mut record = StepRecord::started(
///     TenantId::local(),
///     run,
///     0,
///     StepKind::ModelCall { model: "m".into() },
///     Timestamp::now(),
/// );
/// check_begin_step(&TenantId::local(), &record, &fence)?;
/// record.attempt = 2;
/// let err = check_begin_step(&TenantId::local(), &record, &fence).unwrap_err();
/// assert_eq!(err.code(), ErrorCode::InvalidInput);
/// record.attempt = 1;
/// record.finished_at = Some(Timestamp::now());
/// let err = check_begin_step(&TenantId::local(), &record, &fence).unwrap_err();
/// assert_eq!(err.code(), ErrorCode::InvalidInput);
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn check_begin_step(tenant: &TenantId, record: &StepRecord, fence: &Fence) -> Result<()> {
    ensure_same_tenant(tenant, &record.tenant_id)?;
    ensure_fence_for(fence, &record.run_id)?;
    if record.state != StepState::Started || record.attempt != 1 {
        return Err(Error::invalid_input(format!(
            "begin_step: step {} of run `{}` must be started, attempt 1",
            record.seq, record.run_id
        )));
    }
    if record.finished_at.is_some() || record.usage.is_some() {
        return Err(Error::invalid_input(format!(
            "begin_step: step {} of run `{}` is started and must not carry finished_at or usage",
            record.seq, record.run_id
        )));
    }
    if !record.kind.is_known() {
        return Err(Error::invalid_input(format!(
            "begin_step: step {} of run `{}` has a kind this version does not know",
            record.seq, record.run_id
        )));
    }
    Ok(())
}

/// The argument checks of
/// [`RunStore::finish_step`](crate::connector::RunStore::finish_step), before anything is
/// read: `invalid_input` when `run` is not the record's run, then `internal` when `record`
/// or `run` is of another tenant than `tenant` or `fence` of another run, then
/// `invalid_input` when `record` is still `started`, has no `finished_at`, or has a state
/// this version does not know (no `unknown` state or payload).
///
/// # Errors
///
/// As above.
///
/// ```
/// use krusta_core::ErrorCode;
/// use krusta_core::claim::Fence;
/// use krusta_core::id::{AgentId, TenantId};
/// use krusta_core::journal::{StepKind, StepRecord, StepState, check_finish_step};
/// use krusta_core::run::Run;
/// use krusta_core::time::Timestamp;
///
/// let run = Run::for_agent(AgentId::try_from("support")?);
/// let fence = Fence::new(run.id.clone(), 1);
/// let mut record = StepRecord::started(
///     TenantId::local(),
///     run.id.clone(),
///     0,
///     StepKind::ModelCall { model: "m".into() },
///     Timestamp::now(),
/// );
/// // Still `started`: there is no outcome to write.
/// let err = check_finish_step(&TenantId::local(), &record, &run, &fence).unwrap_err();
/// assert_eq!(err.code(), ErrorCode::InvalidInput);
/// record.state = StepState::Cancelled;
/// record.finished_at = Some(Timestamp::now());
/// check_finish_step(&TenantId::local(), &record, &run, &fence)?;
/// // A `run` other than the record's is the caller's mistake.
/// let other = Run::for_agent(AgentId::try_from("support")?);
/// let err = check_finish_step(&TenantId::local(), &record, &other, &fence).unwrap_err();
/// assert_eq!(err.code(), ErrorCode::InvalidInput);
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn check_finish_step(
    tenant: &TenantId,
    record: &StepRecord,
    run: &Run,
    fence: &Fence,
) -> Result<()> {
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
    if record.finished_at.is_none() {
        return Err(Error::invalid_input(format!(
            "finish_step: step {} of run `{}` has an outcome but no finished_at",
            record.seq, record.run_id
        )));
    }
    if !record.state.is_known() {
        return Err(Error::invalid_input(format!(
            "finish_step: step {} of run `{}` has a state this version does not know",
            record.seq, record.run_id
        )));
    }
    Ok(())
}

/// The first `seq` a page of
/// [`RunStore::list_steps`](crate::connector::RunStore::list_steps) lists: the one after
/// both `after` and the page's `cursor` (a [`MessageCursor`] of the last `seq` listed), or 0
/// when neither is given. A negative cursor lists from the start, like no cursor. `None`
/// when nothing can follow (`after` or the cursor is the largest `seq`).
///
/// ```
/// use krusta_core::journal::{first_listed_seq, step_cursor};
///
/// assert_eq!(first_listed_seq(None, None)?, Some(0));
/// assert_eq!(first_listed_seq(Some(4), Some("2"))?, Some(5));
/// assert_eq!(first_listed_seq(Some(1), Some("6"))?, Some(7));
/// assert_eq!(first_listed_seq(Some(u64::MAX), None)?, None);
/// assert!(first_listed_seq(None, Some("not a cursor")).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
///
/// # Errors
///
/// `invalid_input` for a cursor that is not a [`MessageCursor`].
pub fn first_listed_seq(after: Option<u64>, cursor: Option<&str>) -> Result<Option<u64>> {
    let cursor = cursor
        .map(MessageCursor::try_from)
        .transpose()?
        .and_then(|MessageCursor(seq)| u64::try_from(seq).ok());
    Ok(after
        .into_iter()
        .chain(cursor)
        .max()
        .map_or(Some(0), |last| last.checked_add(1)))
}

/// The cursor of a page of
/// [`RunStore::list_steps`](crate::connector::RunStore::list_steps) that ends with
/// `record`, for [`first_listed_seq`]. A `seq` above `i64::MAX` (which no store keeps)
/// gives the cursor of `i64::MAX`.
///
/// ```
/// use krusta_core::id::{RunId, TenantId};
/// use krusta_core::journal::{StepKind, StepRecord, first_listed_seq, step_cursor};
/// use krusta_core::time::Timestamp;
///
/// let model = StepKind::ModelCall { model: "m".into() };
/// let last = StepRecord::started(TenantId::local(), RunId::generate(), 7, model, Timestamp(1));
/// // The next page starts just after the last record of this one.
/// assert_eq!(first_listed_seq(None, Some(&step_cursor(&last)))?, Some(8));
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[must_use]
pub fn step_cursor(record: &StepRecord) -> String {
    MessageCursor(i64::try_from(record.seq).unwrap_or(i64::MAX)).to_string()
}

/// The attempt that
/// [`RunStore::retry_step`](crate::connector::RunStore::retry_step) gives record `seq` of
/// run `run`, started at `expected`: `expected + 1`.
///
/// ```
/// use krusta_core::ErrorCode;
/// use krusta_core::id::RunId;
/// use krusta_core::journal::next_attempt;
///
/// let run = RunId::generate();
/// assert_eq!(next_attempt(&run, 0, 1)?, 2);
/// assert_eq!(next_attempt(&run, 0, u32::MAX).unwrap_err().code(), ErrorCode::Conflict);
/// # Ok::<(), krusta_core::Error>(())
/// ```
///
/// # Errors
///
/// [`no_attempts_left`] (`conflict`) when `expected` is `u32::MAX`.
pub fn next_attempt(run: &RunId, seq: u64, expected: u32) -> Result<u32> {
    expected
        .checked_add(1)
        .ok_or_else(|| no_attempts_left(run, seq))
}

/// The `conflict` of a `started` record `seq` of run `run` at attempt `u32::MAX`, which
/// [`RunStore::retry_step`](crate::connector::RunStore::retry_step) cannot retry.
#[must_use]
pub fn no_attempts_left(run: &RunId, seq: u64) -> Error {
    Error::conflict(format!("step {seq} of run `{run}` has no attempts left"))
}

/// The `not_found` of a missing record `seq` of run `run`.
#[must_use]
pub fn step_not_found(run: &RunId, seq: u64) -> Error {
    Error::not_found("step", format!("{run}/{seq}"))
}

/// The `conflict` of a write to record `seq` of run `run` that is no longer `started` at
/// `attempt`: another worker retried or finished it first.
#[must_use]
pub fn step_not_started(run: &RunId, seq: u64, attempt: u32) -> Error {
    Error::conflict(format!(
        "step {seq} of run `{run}` is no longer started at attempt {attempt}"
    ))
}

/// The `conflict` of
/// [`RunStore::begin_step`](crate::connector::RunStore::begin_step) when `seq` is not the
/// run's next one, `expected`.
#[must_use]
pub fn unexpected_step_seq(run: &RunId, seq: u64, expected: u64) -> Error {
    Error::conflict(format!(
        "step seq {seq} for run `{run}`, expected {expected}"
    ))
}

impl StepKind {
    /// Whether this version knows the kind and everything in it: `false` for an `unknown`
    /// kind, arguments or wait, which only a newer version can write.
    fn is_known(&self) -> bool {
        match self {
            Self::ModelCall { .. } => true,
            Self::ToolCall { arguments, .. } => arguments.is_known(),
            Self::Wait { wait, .. } => !matches!(wait, WaitKind::Unknown),
            Self::Unknown => false,
        }
    }
}

impl StepState {
    /// Whether this version knows the state and everything in it: `false` for an `unknown`
    /// state or output.
    fn is_known(&self) -> bool {
        match self {
            Self::Started | Self::Failed { .. } | Self::Cancelled => true,
            Self::Completed { output } => output.is_known(),
            Self::Unknown => false,
        }
    }
}

impl Payload {
    /// Whether this version knows the payload's form.
    fn is_known(&self) -> bool {
        !matches!(self, Self::Unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn listings_start_after_both_after_and_the_cursor() {
        assert_eq!(first_listed_seq(None, None).unwrap(), Some(0));
        assert_eq!(first_listed_seq(Some(0), None).unwrap(), Some(1));
        assert_eq!(first_listed_seq(None, Some("3")).unwrap(), Some(4));
        assert_eq!(first_listed_seq(Some(9), Some("3")).unwrap(), Some(10));
        // A negative cursor lists from the start (or from `after`).
        assert_eq!(first_listed_seq(None, Some("-5")).unwrap(), Some(0));
        assert_eq!(first_listed_seq(Some(2), Some("-5")).unwrap(), Some(3));
        // Nothing follows the largest `seq`; the cursor of `i64::MAX` still has a next.
        assert_eq!(first_listed_seq(Some(u64::MAX), Some("1")).unwrap(), None);
        assert_eq!(
            first_listed_seq(None, Some(&i64::MAX.to_string())).unwrap(),
            Some(1 << 63)
        );
        let err = first_listed_seq(None, Some("x")).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
    }

    #[test]
    fn step_cursors_resume_after_their_record() {
        let mut record = StepRecord::started(
            TenantId::local(),
            RunId::generate(),
            41,
            StepKind::ModelCall {
                model: "m".to_owned(),
            },
            Timestamp(1),
        );
        let cursor = step_cursor(&record);
        assert_eq!(first_listed_seq(None, Some(&cursor)).unwrap(), Some(42));
        record.seq = u64::MAX;
        assert_eq!(step_cursor(&record), i64::MAX.to_string());
    }

    #[test]
    fn step_errors_keep_their_codes() {
        use crate::ErrorCode;
        let run = RunId::generate();
        assert_eq!(next_attempt(&run, 3, 1).unwrap(), 2);
        let exhausted = next_attempt(&run, 3, u32::MAX).unwrap_err();
        assert_eq!(exhausted.code(), ErrorCode::Conflict);
        assert_eq!(
            exhausted.message(),
            format!("step 3 of run `{run}` has no attempts left")
        );
        assert_eq!(step_not_found(&run, 3).code(), ErrorCode::NotFound);
        assert_eq!(step_not_started(&run, 3, 2).code(), ErrorCode::Conflict);
        assert_eq!(unexpected_step_seq(&run, 3, 1).code(), ErrorCode::Conflict);
    }

    fn canonical(value: &Value) -> String {
        let mut out = String::new();
        write_canonical(value, &mut out);
        out
    }

    #[test]
    fn canonical_json_sorts_keys_and_drops_whitespace() {
        let value = json!({"b": [1, {"z": null, "a": true}], "a": "x"});
        assert_eq!(
            canonical(&value),
            r#"{"a":"x","b":[1,{"a":true,"z":null}]}"#
        );
    }

    #[test]
    fn canonical_json_sorts_keys_by_utf16_code_units() {
        // U+1F600 is a surrogate pair (0xD83D ...) and sorts before U+FB01 (0xFB01) in
        // UTF-16, although its UTF-8 bytes sort after.
        let value = json!({"\u{fb01}": 1, "\u{1f600}": 2});
        assert_eq!(canonical(&value), "{\"\u{1f600}\":2,\"\u{fb01}\":1}");
    }

    #[test]
    fn canonical_numbers_follow_ecmascript() {
        // Cases from RFC 8785, appendix B.
        let cases = [
            (0.0, "0"),
            (-0.0, "0"),
            (1.0, "1"),
            (-1.5, "-1.5"),
            (1e21, "1e+21"),
            (1e20, "100000000000000000000"),
            (123_456.789, "123456.789"),
            (1e-7, "1e-7"),
            (0.000_001, "0.000001"),
            (4.5e-7, "4.5e-7"),
            (333_333_333.333_333_3, "333333333.3333333"),
            (5e-324, "5e-324"),
            (1.797_693_134_862_315_7e308, "1.7976931348623157e+308"),
            (100.0, "100"),
            (0.1, "0.1"),
            (1.5e-5, "0.000015"),
        ];
        for (number, expected) in cases {
            let mut out = String::new();
            write_es_number(number, &mut out);
            assert_eq!(out, expected, "{number:e}");
        }
        // Exact ties between two shortest forms go to the even digit, as in ECMAScript.
        // Parsed from text: as literals, clippy would ask to shorten them.
        for (number, expected) in [
            ("1054958628518721.25", "1054958628518721.2"),
            ("76644942851885.125", "76644942851885.12"),
            ("2172000000000000.25", "2172000000000000.2"),
        ] {
            let mut out = String::new();
            write_es_number(number.parse().unwrap(), &mut out);
            assert_eq!(out, expected, "{number}");
        }
        assert_eq!(
            canonical(&json!(9_007_199_254_740_993_u64)),
            "9007199254740993"
        );
        assert_eq!(canonical(&json!(-42)), "-42");
    }

    #[test]
    fn canonical_strings_escape_only_what_json_requires() {
        assert_eq!(
            canonical(&json!("a\"b\\c\n\u{1}é/€")),
            "\"a\\\"b\\\\c\\n\\u0001é/€\""
        );
    }

    #[test]
    fn arguments_hash_is_stable_and_checked_on_parse() {
        let hash = ArgumentsHash::of(&json!({}));
        // SHA-256 of `{}`.
        assert_eq!(
            hash.as_str(),
            "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
        );
        let back: ArgumentsHash = serde_json::from_value(json!(hash.as_str())).unwrap();
        assert_eq!(back, hash);
        assert!(ArgumentsHash::try_from("sha256:ABC".to_owned()).is_err());
        assert!(ArgumentsHash::try_from(format!("md5:{}", "0".repeat(64))).is_err());
        assert_ne!(hash, ArgumentsHash::of(&json!({"a": 1})));
    }

    /// A number no Rust type holds still counts in the hash. It parses only with
    /// `serde_json`'s `arbitrary_precision`, so this checks something only under
    /// `cargo test -p krusta-core --features serde_json/arbitrary_precision`.
    #[test]
    fn numbers_beyond_f64_still_change_the_hash() {
        let Ok(huge) = serde_json::from_str::<Value>("[1e400]") else {
            return;
        };
        assert_ne!(ArgumentsHash::of(&huge), ArgumentsHash::of(&json!([])));
    }

    #[test]
    fn arguments_hash_survives_a_round_trip_through_json_text() {
        // Without serde_json's `float_roundtrip`, these parse to a double whose shortest
        // form parses to another one, so stored arguments would hash differently.
        let value: Value =
            serde_json::from_str("[90.529970512418373, 3.458884230780954e-11]").unwrap();
        let stored: Value = serde_json::from_str(&serde_json::to_string(&value).unwrap()).unwrap();
        assert_eq!(ArgumentsHash::of(&stored), ArgumentsHash::of(&value));
    }

    #[test]
    fn records_round_trip_and_unknown_shapes_are_kept_as_unknown() {
        let record = StepRecord::started(
            TenantId::local(),
            RunId::generate(),
            3,
            StepKind::ToolCall {
                call_id: ToolCallId::generate(),
                name: ToolName::from_static("refund"),
                arguments: Payload::Inline {
                    value: json!({"amount": 10}),
                },
                arguments_hash: ArgumentsHash::of(&json!({"amount": 10})),
                effect: ToolEffect::Idempotent,
            },
            Timestamp(1_700_000_000_000),
        );
        let json = serde_json::to_value(&record).unwrap();
        assert_eq!(json["kind"]["type"], "tool_call");
        assert_eq!(json["state"]["type"], "started");
        let back: StepRecord = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(back, record);

        let mut newer = json;
        newer["kind"] = json!({"type": "sub_run", "run_id": "run_x"});
        newer["state"] = json!({"type": "compensated"});
        let back: StepRecord = serde_json::from_value(newer).unwrap();
        assert_eq!(back.kind, StepKind::Unknown);
        assert_eq!(back.state, StepState::Unknown);
    }

    #[test]
    fn wait_records_round_trip() {
        let kind = StepKind::Wait {
            wait: WaitKind::Signal {
                name: SignalName::try_from("payment_received").unwrap(),
            },
            deadline: Some(Timestamp(1)),
            on_timeout: Some(OnWaitTimeout::Fail),
        };
        let json = serde_json::to_value(&kind).unwrap();
        assert_eq!(json["wait"]["type"], "signal");
        assert_eq!(serde_json::from_value::<StepKind>(json).unwrap(), kind);
        let newer: OnWaitTimeout = serde_json::from_value(json!("escalate")).unwrap();
        assert_eq!(newer, OnWaitTimeout::Unknown);
        let newer: WaitKind = serde_json::from_value(json!({"type": "webhook"})).unwrap();
        assert_eq!(newer, WaitKind::Unknown);
        let newer: Payload = serde_json::from_value(json!({"type": "s3", "url": "x"})).unwrap();
        assert_eq!(newer, Payload::Unknown);
    }

    /// Fields only a newer version writes, and an outcome's fields on a `started` record,
    /// are refused before anything is read.
    #[test]
    fn write_checks_refuse_unknown_shapes_and_misplaced_fields() {
        let (tenant, run) = (TenantId::local(), Run::for_agent("a".try_into().unwrap()));
        let fence = Fence::new(run.id.clone(), 1);
        let started = StepRecord::started(
            tenant.clone(),
            run.id.clone(),
            0,
            StepKind::ModelCall { model: "m".into() },
            Timestamp(1),
        );
        let invalid =
            |result: Result<()>| result.unwrap_err().code() == crate::ErrorCode::InvalidInput;
        check_begin_step(&tenant, &started, &fence).unwrap();
        let mut record = started.clone();
        record.usage = Some(Usage::default());
        assert!(invalid(check_begin_step(&tenant, &record, &fence)));
        let mut record = started.clone();
        record.finished_at = Some(Timestamp(2));
        assert!(invalid(check_begin_step(&tenant, &record, &fence)));
        let wait = |wait| StepKind::Wait {
            wait,
            deadline: None,
            on_timeout: None,
        };
        let unknown_arguments = StepKind::ToolCall {
            call_id: ToolCallId::generate(),
            name: ToolName::from_static("refund"),
            arguments: Payload::Unknown,
            arguments_hash: ArgumentsHash::of(&json!({})),
            effect: ToolEffect::Idempotent,
        };
        for kind in [
            StepKind::Unknown,
            unknown_arguments,
            wait(WaitKind::Unknown),
        ] {
            let mut record = started.clone();
            record.kind = kind;
            assert!(invalid(check_begin_step(&tenant, &record, &fence)));
        }

        let mut finished = started;
        finished.finished_at = Some(Timestamp(2));
        finished.state = StepState::Cancelled;
        check_finish_step(&tenant, &finished, &run, &fence).unwrap();
        for state in [
            StepState::Unknown,
            StepState::Completed {
                output: Payload::Unknown,
            },
        ] {
            let mut record = finished.clone();
            record.state = state;
            assert!(invalid(check_finish_step(&tenant, &record, &run, &fence)));
        }
        finished.finished_at = None;
        assert!(invalid(check_finish_step(&tenant, &finished, &run, &fence)));
    }
}
