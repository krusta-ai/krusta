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
}

/// Input of one run.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RunInput {
    /// Id the caller assigned to the run (already stored as `pending`).
    pub run_id: RunId,
    /// Conversation the run continues, if any.
    pub thread_id: Option<ThreadId>,
    /// Owner of the thread and memory, if any.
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
