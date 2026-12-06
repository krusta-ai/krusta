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
//! - Dropping the stream cancels the run.
//! - **The runner persists messages**, not the caller: when `thread_id` is set, the runner
//!   (through its memory) appends the input messages and every [`RunEvent::Message`] to the
//!   thread. The server only stores the [`Run`](crate::run::Run) record and the event log.
//! - A stream that ends without a terminal event is a bug in the runner; the caller then
//!   records `RunFinished { status: failed }` with an `internal` error itself.
//! - [`AgentRunner::resume`] continues a suspended run and follows the same rules.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use futures_core::stream::BoxStream;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::event::RunEvent;
use crate::id::{AgentId, ResourceId, RunId, ThreadId};
use crate::message::Message;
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
#[serde(default)]
#[non_exhaustive]
pub struct RequestContext {
    /// Authenticated user, when known.
    pub user_id: Option<String>,
    /// Tenant (organization, workspace), when known.
    pub tenant_id: Option<String>,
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
    /// A context for an authenticated user.
    ///
    /// ```
    /// use krusta_core::runner::RequestContext;
    ///
    /// let ctx = RequestContext::for_user("ana");
    /// assert_eq!(ctx.user_id.as_deref(), Some("ana"));
    /// ```
    pub fn for_user(user_id: impl Into<String>) -> Self {
        Self {
            user_id: Some(user_id.into()),
            ..Self::default()
        }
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
