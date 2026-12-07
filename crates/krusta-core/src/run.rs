//! Runs: one execution of an agent (and, from phase 4, of a workflow).
//!
//! A run is a small state machine. [`RunStatus::can_transition_to`] is the single source of
//! truth for which transitions are legal, and [`Run::transition`] refuses the rest, so no
//! backend or caller can put a run in an impossible state.

use std::fmt;
use std::ops::{Add, AddAssign};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::{Error, ErrorBody, Result};
use crate::experiment::ExperimentRef;
use crate::id::{AgentId, ResourceId, RunId, TenantId, ThreadId};
use crate::principal::Principal;
use crate::time::Timestamp;
use crate::trace::{SpanId, TraceId};

/// Lifecycle of a run.
///
/// ```text
/// pending ──► running ──► completed
///    │          │  ▲
///    │          ▼  │
///    │       suspended          (waiting for a person or an event)
///    │          │
///    └──────────┴──────► failed | cancelled
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    /// Created, not started.
    Pending,
    /// Executing.
    Running,
    /// Paused, waiting to be resumed (human-in-the-loop, sleep, external event).
    Suspended,
    /// Finished successfully.
    Completed,
    /// Finished with an error.
    Failed,
    /// Stopped by a caller.
    Cancelled,
}

impl RunStatus {
    /// The wire name of the status, as in JSON and query strings.
    ///
    /// ```
    /// use krusta_core::run::RunStatus;
    /// assert_eq!(RunStatus::Suspended.as_str(), "suspended");
    /// ```
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Suspended => "suspended",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether the run has finished and can never change again.
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }

    /// Whether moving from `self` to `next` is legal.
    pub const fn can_transition_to(self, next: Self) -> bool {
        use RunStatus::{Cancelled, Completed, Failed, Pending, Running, Suspended};
        // Exhaustive `match`: adding a status without deciding its transitions is a
        // compile error here.
        match self {
            Pending => matches!(next, Running | Failed | Cancelled),
            Running => matches!(next, Suspended | Completed | Failed | Cancelled),
            Suspended => matches!(next, Running | Failed | Cancelled),
            Completed | Failed | Cancelled => false,
        }
    }
}

impl fmt::Display for RunStatus {
    /// Writes the wire name, as [`RunStatus::as_str`].
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What a run executes. An open enum: targets may be added in `v1` (a workflow target is
/// planned), and readers map any target they do not know to `unknown`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunTarget {
    /// An agent.
    Agent {
        /// The agent.
        agent_id: AgentId,
    },
    /// A target added by a newer version of the protocol, read by an older reader. Never
    /// created by this version.
    ///
    /// Its fields are lost, so a run with this target cannot be executed or resumed, and
    /// must not be written back to storage. It exists only so old readers do not fail on
    /// runs from newer servers.
    #[serde(other)]
    Unknown,
}

/// Why the engine paused a run between two effects (RFC 0012). A paused run is
/// `suspended`, holds no slot, and its `Suspension` has the pause's `type` as reason and
/// the pause as payload.
///
/// A pause is not a journal record: whether a limit was reached or a worker crashed
/// depends on load and luck, not on the run's code, so a replay would not see it again.
///
/// ```
/// use krusta_core::run::RunPause;
/// use krusta_core::time::Timestamp;
///
/// let pause = RunPause::RateLimited { until: Timestamp(1_700_000_000_000) };
/// let json = serde_json::to_value(&pause)?;
/// assert_eq!(json["type"], "rate_limited");
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunPause {
    /// A flow limit is reached. The run wakes up by itself at `until`; resuming it by hand
    /// is `conflict`.
    RateLimited {
        /// When the run continues.
        until: Timestamp,
    },
    /// A budget limit would be crossed by the next call, which did not start. The run
    /// resumes with a raised budget, or is cancelled.
    BudgetExceeded {
        /// Which limit.
        limit: crate::factory::BudgetLimit,
    },
    /// A `non_idempotent` tool call was started and its worker stopped before recording an
    /// outcome. A person answers with an
    /// [`UncertainEffectResolution`](crate::tool::UncertainEffectResolution).
    UncertainEffect {
        /// The journal position of the call.
        seq: u64,
    },
    /// A pause added by a newer version.
    #[serde(other)]
    Unknown,
}

/// What defines an agent's behaviour, as one hash: `sha256:<hex>` of the canonical JSON
/// (as [`ArgumentsHash`](crate::journal::ArgumentsHash)) of a description of the agent.
///
/// The engine builds the description from the agent's instructions (the static text, or a
/// marker for instructions built per run), model id and settings, tool specs and policy
/// names, plus the app's build id when the app sets one. A run records the version that
/// started it, so a worker can tell when it resumes a run started by another version
/// (RFC 0012, [`ResumeVersion`]). Parsing checks the format only.
///
/// ```
/// use krusta_core::run::AgentVersion;
/// use serde_json::json;
///
/// let v1 = AgentVersion::of(&json!({"instructions": "Be brief.", "model": "m1"}));
/// let v2 = AgentVersion::of(&json!({"instructions": "Be brief.", "model": "m2"}));
/// assert_ne!(v1, v2);
/// assert_eq!(AgentVersion::try_from(v1.as_str())?, v1);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AgentVersion(String);

impl AgentVersion {
    /// The version of the agent that `description` describes.
    #[must_use]
    pub fn of(description: &serde_json::Value) -> Self {
        Self(crate::journal::canonical_sha256(description))
    }

    /// The version as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for AgentVersion {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        if crate::journal::is_sha256_hash(&value) {
            Ok(Self(value))
        } else {
            Err(Error::invalid_input(
                "an agent version must be `sha256:` followed by 64 lowercase hex digits",
            ))
        }
    }
}

impl TryFrom<&str> for AgentVersion {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl From<AgentVersion> for String {
    fn from(version: AgentVersion) -> String {
        version.0
    }
}

impl fmt::Display for AgentVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl JsonSchema for AgentVersion {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "AgentVersion".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^sha256:[0-9a-f]{64}$",
            "description": "Hash of what defines an agent's behaviour (instructions, model, tools, policies)."
        })
    }
}

/// What a worker does with a run that another agent version started. A setting of the
/// agent, not a wire type.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ResumeVersion {
    /// Continue with this worker's version and emit
    /// [`RunEvent::AgentVersionChanged`](crate::event::RunEvent::AgentVersionChanged).
    /// Recorded effects are never repeated; the next model call uses the new
    /// instructions, model and tools.
    #[default]
    Latest,
    /// Leave the run for a worker with the same version, for apps that run two versions
    /// side by side during a deploy.
    Pinned,
}

/// Token usage, summed over every model call of a run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Usage {
    /// Tokens sent to the model.
    pub input_tokens: u64,
    /// Tokens generated by the model.
    pub output_tokens: u64,
}

impl Usage {
    /// Input plus output tokens.
    pub const fn total(self) -> u64 {
        self.input_tokens.saturating_add(self.output_tokens)
    }
}

impl Add for Usage {
    type Output = Self;
    fn add(self, rhs: Self) -> Self {
        Self {
            input_tokens: self.input_tokens.saturating_add(rhs.input_tokens),
            output_tokens: self.output_tokens.saturating_add(rhs.output_tokens),
        }
    }
}

impl AddAssign for Usage {
    fn add_assign(&mut self, rhs: Self) {
        *self = *self + rhs;
    }
}

/// One execution, as stored and as returned by the HTTP API.
///
/// `status`, `error` and `pause` are private: [`Run::transition`], [`Run::fail`] and
/// [`Run::pause_with`] are the only ways to change them, and deserialization rejects
/// inconsistent records (an `error` without `failed`, `failed` without an `error`, or a
/// `pause` on a run that is not `suspended`).
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
pub struct Run {
    /// Unique id.
    pub id: RunId,
    /// What runs.
    pub target: RunTarget,
    /// Current status. Read with [`Run::status`], change with [`Run::transition`].
    status: RunStatus,
    /// Conversation the run reads and writes, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    /// Resource of the thread (whose memory the conversation feeds), scoped by its owner, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<ResourceId>,
    /// The tenant the run lives in; records of earlier releases read as `default`.
    #[serde(default = "TenantId::local")]
    pub tenant_id: TenantId,
    /// Who started the run: the subject of the caller's principal; absent when
    /// authentication was off.
    // Also reads the owner object of earlier releases (`deserialize_stored_owner`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::principal::deserialize_stored_owner"
    )]
    #[schemars(with = "Option<Principal>")]
    pub owner: Option<Principal>,
    /// Token usage so far: with a journal, exactly the usage of the steps up to
    /// [`usage_through_seq`](Self::usage_through_seq) (RFC 0012).
    #[serde(default)]
    pub usage: Usage,
    /// The version of the agent that started the run; absent for runs of earlier releases
    /// and for runs that no agent started yet (RFC 0012, "Agent versions").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_version: Option<AgentVersion>,
    /// The highest journal `seq` such that every step at or below it is finished and
    /// counted in [`usage`](Self::usage); absent before the first step finishes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_through_seq: Option<u64>,
    /// The trace of the run's latest segment, when it is traced (RFC 0017). A run resumed
    /// after approval opens a new trace for the resumed segment (RFC 0004), so this moves
    /// to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    /// The root `invoke_agent` span of that segment: the span feedback and online scores
    /// of the run are attached to (RFC 0017). Set together with
    /// [`trace_id`](Self::trace_id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_span_id: Option<SpanId>,
    /// The experiment item the run belongs to, when an experiment started it (RFC 0017).
    /// Recovery never restarts such a run, and online scoring ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experiment: Option<ExperimentRef>,
    /// Set exactly when `status` is `failed`; a run with `error` and any other status (or
    /// `failed` without `error`) is invalid and rejected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<ErrorBody>,
    /// Why a `suspended` run waits, when the engine paused it (a rate limit, a budget, an
    /// uncertain effect) rather than a tool approval. Read with [`Run::pause`]; only a
    /// `suspended` run has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pause: Option<RunPause>,
    /// Creation time.
    pub created_at: Timestamp,
    /// Time of the last change.
    pub updated_at: Timestamp,
}

/// Unchecked fields of a [`Run`], for backends that store runs as columns.
///
/// Convert with `Run::try_from(record)`, which checks the same invariants as
/// deserialization.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct RunRecord {
    /// Unique id ([`Run::id`]).
    pub id: RunId,
    /// What runs ([`Run::target`]).
    pub target: RunTarget,
    /// Current status ([`Run::status`]).
    pub status: RunStatus,
    /// Conversation the run reads and writes, if any ([`Run::thread_id`]).
    #[serde(default)]
    pub thread_id: Option<ThreadId>,
    /// Resource of the thread (whose memory the conversation feeds), scoped by its owner, if
    /// any ([`Run::resource_id`]).
    #[serde(default)]
    pub resource_id: Option<ResourceId>,
    /// The tenant the run lives in ([`Run::tenant_id`]).
    #[serde(default = "TenantId::local")]
    pub tenant_id: TenantId,
    /// Who started the run ([`Run::owner`]); reads the owner object of earlier releases
    /// too.
    #[serde(
        default,
        deserialize_with = "crate::principal::deserialize_stored_owner"
    )]
    pub owner: Option<Principal>,
    /// Token usage so far ([`Run::usage`]).
    #[serde(default)]
    pub usage: Usage,
    /// The version of the agent that started the run ([`Run::agent_version`]).
    #[serde(default)]
    pub agent_version: Option<AgentVersion>,
    /// The journal `seq` that [`usage`](Self::usage) is complete up to
    /// ([`Run::usage_through_seq`]).
    #[serde(default)]
    pub usage_through_seq: Option<u64>,
    /// The trace of the run's latest segment ([`Run::trace_id`]).
    #[serde(default)]
    pub trace_id: Option<TraceId>,
    /// The root span of that segment ([`Run::root_span_id`]).
    #[serde(default)]
    pub root_span_id: Option<SpanId>,
    /// The experiment item the run belongs to ([`Run::experiment`]).
    #[serde(default)]
    pub experiment: Option<ExperimentRef>,
    /// Why the run failed ([`Run::error`]). Must be set exactly when `status` is `failed`,
    /// or the conversion to [`Run`] fails.
    #[serde(default)]
    pub error: Option<ErrorBody>,
    /// Why the run is paused ([`Run::pause`]). Only a `suspended` run may have one, or the
    /// conversion to [`Run`] fails.
    #[serde(default)]
    pub pause: Option<RunPause>,
    /// Creation time ([`Run::created_at`]).
    pub created_at: Timestamp,
    /// Time of the last change ([`Run::updated_at`]).
    pub updated_at: Timestamp,
}

impl<'de> Deserialize<'de> for Run {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let record = RunRecord::deserialize(deserializer)?;
        Self::try_from(record).map_err(serde::de::Error::custom)
    }
}

impl TryFrom<RunRecord> for Run {
    type Error = Error;
    fn try_from(r: RunRecord) -> Result<Self> {
        if (r.status == RunStatus::Failed) != r.error.is_some() {
            return Err(Error::invalid_input(format!(
                "run `{}`: `error` must be set exactly when status is failed",
                r.id
            )));
        }
        if r.pause.is_some() && r.status != RunStatus::Suspended {
            return Err(Error::invalid_input(format!(
                "run `{}`: only a suspended run may have a `pause`",
                r.id
            )));
        }
        Ok(Self {
            id: r.id,
            target: r.target,
            status: r.status,
            thread_id: r.thread_id,
            resource_id: r.resource_id,
            tenant_id: r.tenant_id,
            owner: r.owner,
            usage: r.usage,
            agent_version: r.agent_version,
            usage_through_seq: r.usage_through_seq,
            trace_id: r.trace_id,
            root_span_id: r.root_span_id,
            experiment: r.experiment,
            error: r.error,
            pause: r.pause,
            created_at: r.created_at,
            updated_at: r.updated_at,
        })
    }
}

impl Run {
    /// A new pending run of an agent.
    pub fn for_agent(agent_id: AgentId) -> Self {
        let now = Timestamp::now();
        Self {
            id: RunId::generate(),
            target: RunTarget::Agent { agent_id },
            status: RunStatus::Pending,
            thread_id: None,
            resource_id: None,
            tenant_id: TenantId::local(),
            owner: None,
            usage: Usage::default(),
            agent_version: None,
            usage_through_seq: None,
            trace_id: None,
            root_span_id: None,
            experiment: None,
            error: None,
            pause: None,
            created_at: now,
            updated_at: now,
        }
    }

    /// Current status.
    pub const fn status(&self) -> RunStatus {
        self.status
    }

    /// Why the run failed. `Some` exactly when the status is `failed`.
    pub const fn error(&self) -> Option<&ErrorBody> {
        self.error.as_ref()
    }

    /// Why the run is paused: `Some` only while it is `suspended` by the engine (a rate
    /// limit, a budget, an uncertain effect), `None` for a tool approval or any other status.
    pub const fn pause(&self) -> Option<&RunPause> {
        self.pause.as_ref()
    }

    /// Moves the run to `next`, clearing any [`pause`](Self::pause). Use [`Run::fail`] to
    /// move to `failed` and [`Run::pause_with`] to suspend it with a pause.
    ///
    /// Returns a [`Conflict`](crate::ErrorCode::Conflict) error, and leaves the run
    /// unchanged, when the transition is illegal.
    pub fn transition(&mut self, next: RunStatus) -> Result<()> {
        if next == RunStatus::Failed {
            return Err(Error::invalid_input(
                "use Run::fail to record why the run failed",
            ));
        }
        self.check_transition(next)?;
        self.status = next;
        self.pause = None;
        self.updated_at = Timestamp::now();
        Ok(())
    }

    /// Suspends the run with `pause` (RFC 0012, "Flow control"). Same transition rules as
    /// [`Run::transition`] to `suspended`; the pause is cleared by the next transition.
    ///
    /// ```
    /// use krusta_core::id::AgentId;
    /// use krusta_core::run::{Run, RunPause, RunStatus};
    ///
    /// let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
    /// run.transition(RunStatus::Running).unwrap();
    /// run.pause_with(RunPause::UncertainEffect { seq: 3 }).unwrap();
    /// assert_eq!(run.status(), RunStatus::Suspended);
    /// run.transition(RunStatus::Running).unwrap();
    /// assert_eq!(run.pause(), None);
    /// ```
    pub fn pause_with(&mut self, pause: RunPause) -> Result<()> {
        self.check_transition(RunStatus::Suspended)?;
        self.status = RunStatus::Suspended;
        self.pause = Some(pause);
        self.updated_at = Timestamp::now();
        Ok(())
    }

    /// Marks the run as failed with `error`, clearing any [`pause`](Self::pause).
    pub fn fail(&mut self, error: &Error) -> Result<()> {
        self.check_transition(RunStatus::Failed)?;
        self.status = RunStatus::Failed;
        self.error = Some(error.to_body());
        self.pause = None;
        self.updated_at = Timestamp::now();
        Ok(())
    }

    fn check_transition(&self, next: RunStatus) -> Result<()> {
        if !self.status.can_transition_to(next) {
            return Err(Error::conflict(format!(
                "run `{}` cannot go from {} to {next}",
                self.id, self.status
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn as_str_matches_serde() {
        for status in [
            RunStatus::Pending,
            RunStatus::Running,
            RunStatus::Suspended,
            RunStatus::Completed,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ] {
            assert_eq!(
                serde_json::to_value(status).ok(),
                Some(serde_json::Value::from(status.as_str()))
            );
        }
    }

    use super::*;

    #[test]
    fn run_pauses_round_trip_and_keep_unknown_kinds() {
        for pause in [
            RunPause::RateLimited {
                until: Timestamp(5),
            },
            RunPause::BudgetExceeded {
                limit: crate::factory::BudgetLimit::Tokens,
            },
            RunPause::UncertainEffect { seq: 4 },
        ] {
            let value = serde_json::to_value(&pause).unwrap();
            assert_eq!(serde_json::from_value::<RunPause>(value).unwrap(), pause);
        }
        assert_eq!(
            serde_json::to_value(RunPause::UncertainEffect { seq: 4 }).unwrap(),
            serde_json::json!({"type": "uncertain_effect", "seq": 4})
        );
        let newer: RunPause =
            serde_json::from_value(serde_json::json!({"type": "maintenance"})).unwrap();
        assert_eq!(newer, RunPause::Unknown);
    }

    #[test]
    fn run_execution_fields_round_trip_and_pause_needs_suspended() {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        run.agent_version = Some(AgentVersion::of(&serde_json::json!({"model": "m"})));
        run.usage_through_seq = Some(7);
        run.transition(RunStatus::Running).unwrap();
        run.pause_with(RunPause::RateLimited {
            until: Timestamp(9),
        })
        .unwrap();
        let mut json = serde_json::to_value(&run).unwrap();
        assert_eq!(
            json["pause"],
            serde_json::json!({"type": "rate_limited", "until": 9})
        );
        assert_eq!(json["usage_through_seq"], serde_json::json!(7));
        assert_eq!(serde_json::from_value::<Run>(json.clone()).unwrap(), run);

        json["status"] = serde_json::json!("running");
        assert!(serde_json::from_value::<Run>(json).is_err());

        let pending = Run::for_agent(AgentId::try_from("support").unwrap());
        let json = serde_json::to_value(&pending).unwrap();
        for field in ["agent_version", "usage_through_seq", "pause"] {
            assert!(json.get(field).is_none(), "{field}");
        }
    }

    #[test]
    fn experiment_runs_keep_their_item() {
        use crate::experiment::ExperimentRef;
        use crate::id::{DatasetItemId, ExperimentId};

        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        let json = serde_json::to_value(&run).unwrap();
        assert!(json.get("experiment").is_none());

        run.experiment = Some(ExperimentRef::new(
            ExperimentId::try_from("exp_1").unwrap(),
            DatasetItemId::try_from("dsi_1").unwrap(),
        ));
        let json = serde_json::to_value(&run).unwrap();
        assert_eq!(
            json["experiment"],
            serde_json::json!({"experiment_id": "exp_1", "item_id": "dsi_1"})
        );
        assert_eq!(serde_json::from_value::<Run>(json).unwrap(), run);
    }

    #[test]
    fn transitions_and_failure_clear_the_pause() {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        let pause = RunPause::UncertainEffect { seq: 2 };
        assert_eq!(
            run.pause_with(pause.clone()).unwrap_err().code(),
            crate::ErrorCode::Conflict
        );
        assert_eq!(run.pause(), None);
        run.transition(RunStatus::Running).unwrap();
        run.pause_with(pause.clone()).unwrap();
        assert_eq!(run.pause(), Some(&pause));
        run.fail(&Error::internal("boom")).unwrap();
        assert_eq!(run.pause(), None);
    }

    #[test]
    fn agent_version_ignores_key_order_and_checks_its_format() {
        let a = AgentVersion::of(&serde_json::json!({"model": "m", "tools": ["a", "b"]}));
        let b = AgentVersion::of(&serde_json::json!({"tools": ["a", "b"], "model": "m"}));
        assert_eq!(a, b);
        let json = serde_json::to_value(&a).unwrap();
        assert_eq!(serde_json::from_value::<AgentVersion>(json).unwrap(), a);
        assert!(serde_json::from_value::<AgentVersion>(serde_json::json!("v1")).is_err());
        assert_eq!(ResumeVersion::default(), ResumeVersion::Latest);
    }

    const ALL: [RunStatus; 6] = [
        RunStatus::Pending,
        RunStatus::Running,
        RunStatus::Suspended,
        RunStatus::Completed,
        RunStatus::Failed,
        RunStatus::Cancelled,
    ];

    #[test]
    fn display_is_the_wire_name() {
        for status in ALL {
            assert_eq!(status.to_string(), status.as_str());
        }
    }

    #[test]
    fn conflict_message_uses_wire_names() {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        let err = run.transition(RunStatus::Completed).unwrap_err();
        assert!(
            err.message().contains("from pending to completed"),
            "{}",
            err.message()
        );
    }

    #[test]
    fn terminal_states_never_move() {
        for from in ALL.into_iter().filter(|s| s.is_terminal()) {
            for to in ALL {
                assert!(!from.can_transition_to(to), "{from:?} -> {to:?}");
            }
        }
    }

    #[test]
    fn happy_path_with_suspension() {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        for next in [
            RunStatus::Running,
            RunStatus::Suspended,
            RunStatus::Running,
            RunStatus::Completed,
        ] {
            run.transition(next).unwrap();
        }
        assert_eq!(run.status(), RunStatus::Completed);
    }

    #[test]
    fn illegal_transition_leaves_run_unchanged() {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        let before = run.clone();
        let err = run.transition(RunStatus::Completed).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::Conflict);
        assert_eq!(run, before);
    }

    #[test]
    fn failing_records_the_error() {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        assert!(
            run.transition(RunStatus::Failed).is_err(),
            "must go through fail()"
        );
        run.fail(&Error::invalid_input("bad")).unwrap();
        assert_eq!(run.status(), RunStatus::Failed);
        assert_eq!(
            run.error().map(|e| e.code),
            Some(crate::ErrorCode::InvalidInput)
        );
    }

    #[test]
    fn inconsistent_records_are_rejected() {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        run.transition(RunStatus::Running).unwrap();
        let mut value = serde_json::to_value(&run).unwrap();
        assert_eq!(serde_json::from_value::<Run>(value.clone()).unwrap(), run);
        value["status"] = "completed".into();
        value["error"] = serde_json::json!({"code": "internal", "message": "x"});
        assert!(serde_json::from_value::<Run>(value.clone()).is_err());
        value["status"] = "failed".into();
        value.as_object_mut().unwrap().remove("error");
        assert!(serde_json::from_value::<Run>(value).is_err());
    }

    #[test]
    fn unknown_target_reads_as_unknown() {
        let run = Run::for_agent(AgentId::try_from("support").unwrap());
        let mut value = serde_json::to_value(&run).unwrap();
        value["target"] = serde_json::json!({"type": "workflow", "workflow_id": "w1"});
        let read: Run = serde_json::from_value(value).unwrap();
        assert_eq!(read.target, RunTarget::Unknown);
    }

    #[test]
    fn usage_adds_up() {
        let mut total = Usage {
            input_tokens: 10,
            output_tokens: 5,
        };
        total += Usage {
            input_tokens: 1,
            output_tokens: 2,
        };
        assert_eq!(total.total(), 18);
    }
}
