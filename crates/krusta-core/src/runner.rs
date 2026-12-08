//! What a server needs from something it runs: the [`AgentRunner`] trait.
//!
//! `krusta-agent` implements it for `Agent`, and `krusta-server` serves any
//! `Arc<dyn AgentRunner>`. Keeping the trait here means the server and the agent runtime
//! do not depend on each other, and tests can serve a scripted fake.
//!
//! # Contract
//!
//! - [`AgentRunner::start`] returns a stream of [`RunEvent`]s **without** sequence numbers;
//!   the caller numbers them. The stream always ends with exactly one
//!   [`RunEvent::RunFinished`] (or [`RunEvent::Suspended`] when the run waits to be
//!   resumed). Errors during the run become `RunFinished { status: failed, error }`, not an
//!   `Err` from `start`; `start` fails only when the run cannot begin (for example invalid
//!   input).
//! - [`RunEvent::Message`] is emitted once for each completed assistant message and each
//!   tool-results message, in order.
//! - [`RunEvent::Usage`] is emitted once after each model call with that call's tokens. When
//!   a runner emits them, the caller sums them for the run's usage (so a cancelled run keeps
//!   the usage of finished calls) and the `usage` of `RunFinished` is informational; a
//!   runner that emits none reports its usage only in `RunFinished`.
//! - A traced runner emits [`RunEvent::TraceStarted`] right after `RunStarted`, and first in
//!   a resumed stream, with the trace and root span of that segment (RFC 0017). The caller
//!   copies both ids to [`Run::trace_id`](crate::run::Run::trace_id) and
//!   [`Run::root_span_id`](crate::run::Run::root_span_id).
//! - Dropping the stream cancels the run.
//! - **The runner persists messages**, not the caller: when `thread_id` is set, the runner
//!   (through its memory) appends the input messages and every [`RunEvent::Message`] to the
//!   thread. The server only stores the [`Run`](crate::run::Run) record and the event log.
//! - A stream that ends without a terminal event is a bug in the runner; the caller then
//!   records `RunFinished { status: failed }` with an `internal` error itself.
//! - [`AgentRunner::resume`] continues a suspended run and follows the same rules.
//! - The caller, not the runner, stores [`RunInput::experiment`] as
//!   [`Run::experiment`](crate::run::Run::experiment) before calling `start` (RFC 0017).
//! - A runner whose [`AgentRunner::supports_tool_mocks`] is `true` passes every tool call
//!   of a run with [`RunInput::tool_mocks`] through [`MockSet::take`] after argument
//!   validation and before the policy chain, for all calls of one model response in
//!   their order before running any; it never runs a tool the set refuses, and fails the
//!   run with [`ErrorCode::MockFailed`](crate::ErrorCode::MockFailed) when the set
//!   fails. On such a runner, a run with [`RunInput::tool_mocks`] or
//!   [`RunInput::experiment`] set never suspends (a resumed run carries no mocks): it
//!   fails instead. A runner whose method returns `false` is never given mocks.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use futures_core::stream::BoxStream;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::dataset::MockSet;
use crate::error::{Error, Result};
use crate::event::RunEvent;
use crate::experiment::ExperimentRef;
use crate::id::{AgentId, ResourceId, RunId, ThreadId, UserId};
use crate::message::Message;
use crate::online::OnlineScorer;
use crate::principal::{Caller, Principal};
use crate::scope::Scope;
use crate::tool::ToolSpec;

/// Who is calling, and anything the application attached to the request.
///
/// Built by the server's authentication (`krusta-server`) and passed to agents and tools,
/// for example to pick instructions per tenant.
///
/// Serializable so stores can keep it with a queued run ([`QueuedRun`]); it is not a wire
/// type of the HTTP API.
///
/// [`QueuedRun`]: crate::connector::QueuedRun
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RequestContextRepr")]
#[non_exhaustive]
pub struct RequestContext {
    /// Who calls, where and with which roles (RFC 0011). Authenticators fill it from the
    /// credential, never from a request body or a header the client chooses.
    pub caller: Caller,
    /// Free-form values set by middleware or the application.
    pub values: Map<String, Value>,
    /// Typed values set by Rust middleware or the application, one per type (a database
    /// handle, a parsed claims struct). Not serialized: a queued run read back from a
    /// store has none. An agent keeps the context (and so these values) while a run waits
    /// for approval, up to its `suspended_run_ttl`; the resumed run's tools see this
    /// context, not the approver's.
    #[serde(skip)]
    pub extensions: Extensions,
}

impl RequestContext {
    /// A context for `caller`.
    pub fn new(caller: Caller) -> Self {
        Self {
            caller,
            ..Self::default()
        }
    }

    /// A context for an authenticated user in the local scope.
    ///
    /// ```
    /// use krusta_core::id::UserId;
    /// use krusta_core::principal::Principal;
    /// use krusta_core::runner::RequestContext;
    ///
    /// let ana = UserId::try_from("ana")?;
    /// let ctx = RequestContext::for_user(ana.clone());
    /// assert_eq!(ctx.caller.principal, Some(Principal::User { user_id: ana }));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn for_user(user_id: UserId) -> Self {
        Self::new(Caller::new(
            Some(Principal::User { user_id }),
            Scope::local(),
        ))
    }

    /// The free-form [`values`](Self::values) parsed as `T`.
    ///
    /// Fails with `invalid_input` when they do not match `T`. The message never quotes the
    /// values (they may hold secrets); the parse error is only its source.
    ///
    /// ```
    /// use krusta_core::runner::RequestContext;
    ///
    /// #[derive(serde::Deserialize)]
    /// struct Values {
    ///     plan: String,
    /// }
    ///
    /// let mut ctx = RequestContext::default();
    /// assert!(ctx.values_as::<Values>().is_err());
    /// ctx.values.insert("plan".into(), "pro".into());
    /// assert_eq!(ctx.values_as::<Values>()?.plan, "pro");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn values_as<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_value(Value::Object(self.values.clone())).map_err(|err| {
            Error::invalid_input("the request context values do not have the expected shape")
                .with_source(err)
        })
    }
}

/// The stored shape of a [`RequestContext`]. Earlier releases stored `user_id` and
/// `tenant_id` strings instead of `caller`; a `user_id` alone reads as a user in the local
/// scope, and a `tenant_id` fails (RFC 0011, "Breaking changes").
#[derive(Default, Deserialize)]
#[serde(default)]
struct RequestContextRepr {
    caller: Option<Caller>,
    values: Map<String, Value>,
    user_id: Option<String>,
    tenant_id: Option<String>,
}

impl TryFrom<RequestContextRepr> for RequestContext {
    type Error = Error;
    fn try_from(repr: RequestContextRepr) -> Result<Self> {
        if repr.tenant_id.is_some() {
            return Err(Error::invalid_input(
                "a request context with a tenant from an earlier release needs a migration to a tenant (RFC 0011)",
            ));
        }
        let caller = match (repr.caller, repr.user_id) {
            (Some(caller), None) => caller,
            (None, Some(user_id)) => Caller::new(
                Some(Principal::User {
                    user_id: user_id.try_into()?,
                }),
                Scope::local(),
            ),
            (None, None) => Caller::default(),
            (Some(_), Some(_)) => {
                return Err(Error::invalid_input(
                    "a request context has either `caller` or the earlier `user_id`, not both",
                ));
            }
        };
        Ok(Self {
            caller,
            values: repr.values,
            extensions: Extensions::default(),
        })
    }
}

/// A map from a type to one value of that type, for [`RequestContext::extensions`].
///
/// Values are kept in an `Arc`, so cloning a context is cheap and clones share them. Two
/// maps are equal when they hold the same types with the same shared values (clones of
/// one map are equal; separately inserted equal values are not).
///
/// ```
/// use krusta_core::runner::RequestContext;
///
/// #[derive(Debug, PartialEq)]
/// struct Plan(&'static str);
///
/// let mut ctx = RequestContext::default();
/// ctx.extensions.insert(Plan("pro"));
/// assert_eq!(ctx.extensions.get::<Plan>(), Some(&Plan("pro")));
/// assert_eq!(ctx.extensions.get::<String>(), None);
/// ```
#[derive(Clone, Default)]
pub struct Extensions {
    map: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl Extensions {
    /// Stores `value`, returning `true` when it replaced a value of the same type.
    pub fn insert<T: Any + Send + Sync>(&mut self, value: T) -> bool {
        self.map
            .insert(TypeId::of::<T>(), Arc::new(value))
            .is_some()
    }

    /// The value of type `T`, if any.
    #[must_use]
    pub fn get<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.map
            .get(&TypeId::of::<T>())
            .and_then(|value| value.downcast_ref::<T>())
    }

    /// Removes the value of type `T`; `true` when there was one.
    pub fn remove<T: Any + Send + Sync>(&mut self) -> bool {
        self.map.remove(&TypeId::of::<T>()).is_some()
    }

    /// Number of stored values.
    #[must_use]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Whether no value is stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }
}

impl fmt::Debug for Extensions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Extensions")
            .field("len", &self.map.len())
            .finish_non_exhaustive()
    }
}

impl PartialEq for Extensions {
    fn eq(&self, other: &Self) -> bool {
        self.map.len() == other.map.len()
            && self.map.iter().all(|(id, value)| {
                other
                    .map
                    .get(id)
                    .is_some_and(|theirs| Arc::ptr_eq(value, theirs))
            })
    }
}

/// Input of one run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunInput {
    /// Id the caller assigned to the run (already stored as `pending`).
    pub run_id: RunId,
    /// Conversation the run continues, if any.
    pub thread_id: Option<ThreadId>,
    /// Resource of the thread (whose memory the conversation feeds), scoped by its owner, if any.
    pub resource_id: Option<ResourceId>,
    /// New messages for this run, usually one user message.
    pub messages: Vec<Message>,
    /// Who is calling.
    pub context: RequestContext,
    /// Serve tool calls from these recorded results (an experiment item, RFC 0017). A
    /// runner that honours it says so with [`AgentRunner::supports_tool_mocks`]; its tool
    /// loop checks the set after argument validation and before the policy chain.
    pub tool_mocks: Option<Arc<MockSet>>,
    /// The experiment item the run belongs to (RFC 0017). The caller stores it as
    /// [`Run::experiment`](crate::run::Run::experiment) before calling
    /// [`AgentRunner::start`]. An experiment run must not wait: a runner that serves mocks
    /// fails it instead of suspending, and the experiment runner cancels any other
    /// runner's run that suspends.
    pub experiment: Option<ExperimentRef>,
}

impl RunInput {
    /// Input with only a run id and messages.
    pub fn new(run_id: RunId, messages: Vec<Message>) -> Self {
        Self {
            run_id,
            thread_id: None,
            resource_id: None,
            messages,
            context: RequestContext::default(),
            tool_mocks: None,
            experiment: None,
        }
    }

    /// Sets the thread.
    #[must_use]
    pub fn with_thread(mut self, thread_id: Option<ThreadId>) -> Self {
        self.thread_id = thread_id;
        self
    }

    /// Sets the resource.
    #[must_use]
    pub fn with_resource(mut self, resource_id: Option<ResourceId>) -> Self {
        self.resource_id = resource_id;
        self
    }

    /// Sets the request context.
    #[must_use]
    pub fn with_context(mut self, context: RequestContext) -> Self {
        self.context = context;
        self
    }

    /// Serves tool calls from `mocks` (see [`RunInput::tool_mocks`]).
    #[must_use]
    pub fn with_tool_mocks(mut self, mocks: Arc<MockSet>) -> Self {
        self.tool_mocks = Some(mocks);
        self
    }

    /// Marks the run as an experiment item's (see [`RunInput::experiment`]).
    #[must_use]
    pub fn with_experiment(mut self, experiment: ExperimentRef) -> Self {
        self.experiment = Some(experiment);
        self
    }
}

/// Something a server can run: an agent today, a workflow later. See the
/// [module docs](self) for the contract.
#[async_trait]
pub trait AgentRunner: Send + Sync {
    /// Stable id, used in URLs.
    fn id(&self) -> &AgentId;

    /// What the agent does, for display.
    fn description(&self) -> Option<&str> {
        None
    }

    /// Tools the agent can call.
    fn tools(&self) -> Vec<ToolSpec>;

    /// Whether this runner honours [`RunInput::tool_mocks`] (RFC 0017). Provided: `false`,
    /// so an experiment never sends mocks to a runner that would ignore them and run the
    /// real tools. See the [module docs](self) for what returning `true` commits to.
    fn supports_tool_mocks(&self) -> bool {
        false
    }

    /// The scorers that grade a sample of this runner's production runs (RFC 0017,
    /// online scoring). The server lists them and re-scores stored traces with them.
    /// Provided: none.
    fn online_scorers(&self) -> &[OnlineScorer] {
        &[]
    }

    /// Starts a run.
    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>>;

    /// Resumes a suspended run with `payload` (for example a tool approval).
    ///
    /// The default returns `unsupported`.
    async fn resume(
        &self,
        run_id: &RunId,
        payload: Value,
        context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        let _ = (payload, context);
        Err(Error::unsupported(format!(
            "agent `{}` cannot resume run `{run_id}`",
            self.id()
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ana() -> RequestContext {
        RequestContext::for_user(UserId::try_from("ana").unwrap())
    }

    #[test]
    fn run_inputs_carry_mocks_and_their_experiment() {
        use crate::dataset::UnmockedToolPolicy;
        use crate::experiment::ExperimentRef;
        use crate::id::{DatasetItemId, ExperimentId};

        let run_id = RunId::try_from("run_1").unwrap();
        let plain = RunInput::new(run_id.clone(), Vec::new());
        assert!(plain.tool_mocks.is_none() && plain.experiment.is_none());

        let mocks = Arc::new(MockSet::new(Vec::new(), UnmockedToolPolicy::Deny));
        let item = ExperimentRef::new(
            ExperimentId::try_from("exp_1").unwrap(),
            DatasetItemId::try_from("dsi_1").unwrap(),
        );
        let input = RunInput::new(run_id, Vec::new())
            .with_tool_mocks(Arc::clone(&mocks))
            .with_experiment(item.clone());
        assert!(
            input
                .tool_mocks
                .is_some_and(|set| Arc::ptr_eq(&set, &mocks))
        );
        assert_eq!(input.experiment, Some(item));
    }

    struct Plain(AgentId);

    #[async_trait]
    impl AgentRunner for Plain {
        fn id(&self) -> &AgentId {
            &self.0
        }
        fn tools(&self) -> Vec<ToolSpec> {
            Vec::new()
        }
        async fn start(&self, _input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
            Err(Error::unsupported("not run in this test"))
        }
    }

    #[test]
    fn runners_do_not_serve_mocks_unless_they_say_so() {
        let runner = Plain(AgentId::try_from("plain").unwrap());
        assert!(!runner.supports_tool_mocks());
        assert!(runner.online_scorers().is_empty());
    }

    #[test]
    fn contexts_round_trip_with_their_caller() {
        let mut ctx = ana();
        ctx.values.insert("plan".into(), "pro".into());
        let json = serde_json::to_value(&ctx).unwrap();
        assert_eq!(json["caller"]["principal"]["type"], "user");
        assert_eq!(serde_json::from_value::<RequestContext>(json).unwrap(), ctx);
    }

    #[test]
    fn contexts_of_earlier_releases_keep_their_user() {
        let earlier = json!({ "user_id": "ana", "values": { "plan": "pro" } });
        let ctx: RequestContext = serde_json::from_value(earlier).unwrap();
        assert_eq!(ctx.caller, ana().caller);
        assert_eq!(ctx.values["plan"], "pro");
        assert_eq!(
            serde_json::from_value::<RequestContext>(json!({})).unwrap(),
            RequestContext::default()
        );
    }

    #[test]
    fn earlier_contexts_with_a_tenant_or_both_shapes_fail() {
        for bad in [
            json!({ "user_id": "ana", "tenant_id": "acme" }),
            json!({ "tenant_id": "acme" }),
            json!({ "user_id": "ana", "caller": {} }),
            json!({ "user_id": "" }),
        ] {
            assert!(
                serde_json::from_value::<RequestContext>(bad.clone()).is_err(),
                "{bad}"
            );
        }
    }
}
