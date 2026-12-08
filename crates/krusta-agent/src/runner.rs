//! `impl AgentRunner for Agent`, so `krusta-server` can serve agents.

use std::sync::Arc;

use async_trait::async_trait;
use futures_core::stream::BoxStream;
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, RunId};
use krusta_core::online::OnlineScorer;
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::{ToolApprovalResponse, ToolSpec};
use krusta_core::{Error, Result};
use serde_json::Value;

use crate::agent::{Agent, end_trace};
use crate::input::AgentInput;
use crate::options::GenerateOptions;
use crate::run_loop::RunState;
use crate::stream::AgentStream;
use crate::trace::SpanError;

/// Runs the agent for a server.
///
/// `start` validates the input (it fails with `invalid_input` for an empty message list,
/// or with memory for a thread without a resource), recalls the thread's history when the
/// agent has [memory](crate::AgentBuilder::memory) (it fails with `not_found` for a thread
/// of another resource), and returns an [`AgentStream`], so the events follow the runner
/// contract.
///
/// **Persistence.** With memory, a thread and a resource, the runner persists the input
/// messages and every [`RunEvent::Message`] to the thread, in order, when the run
/// completes; a failed run persists nothing. Without memory nothing is persisted, and
/// `thread_id` and `resource_id` only reach the tools.
///
/// **Tool approval.** A call that needs approval ends the stream with `suspended` (see
/// [`AgentStream`]); `resume` continues it with a [`ToolApprovalResponse`] payload.
#[async_trait]
impl AgentRunner for Agent {
    fn id(&self) -> &AgentId {
        Agent::id(self)
    }

    fn description(&self) -> Option<&str> {
        Agent::description(self)
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Agent::tools(self)
    }

    /// The scorers set with [`AgentBuilder::online_scorer`](crate::AgentBuilder::online_scorer).
    fn online_scorers(&self) -> &[OnlineScorer] {
        self.config()
            .online
            .as_ref()
            .map_or(&[], |online| online.scorers.as_slice())
    }

    /// `true`: the tool loop serves [`RunInput::tool_mocks`] (RFC 0017).
    fn supports_tool_mocks(&self) -> bool {
        true
    }

    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        let RunInput {
            run_id,
            thread_id,
            resource_id,
            messages,
            context,
            tool_mocks,
            experiment,
            ..
        } = input;
        let mut options = GenerateOptions::default().with_context(context);
        options.thread_id = thread_id;
        options.resource_id = resource_id;
        let mut state = RunState::new(
            Arc::clone(self.config()),
            run_id.clone(),
            AgentInput::new(messages),
            options,
            None,
        )?;
        state.serve_experiment(tool_mocks, experiment);
        if let Err(err) = state.load_history().await {
            end_trace(state.tracer(), Some(SpanError::Run(&err))).await;
            return Err(err);
        }
        Ok(Box::pin(AgentStream::new(
            run_id,
            Ok(state),
            Arc::clone(self.suspended()),
        )))
    }

    /// Resumes a run suspended for tool approval. `payload` is a
    /// [`ToolApprovalResponse`], such as `{"approved": true}`; anything else is
    /// `invalid_input`. Fails before streaming (and leaves the run suspended) like
    /// [`Agent::resume_stream`]. `context` is not used: the run keeps the instructions it
    /// resolved when it started.
    async fn resume(
        &self,
        run_id: &RunId,
        payload: Value,
        context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        let _ = context;
        let response: ToolApprovalResponse = serde_json::from_value(payload).map_err(|err| {
            Error::invalid_input(format!(
                "run `{run_id}`: the resume payload is not a tool approval: {err}"
            ))
            .with_source(err)
        })?;
        Ok(Box::pin(self.resume_stream(run_id, response)?))
    }
}
