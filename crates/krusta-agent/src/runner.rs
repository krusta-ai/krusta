//! `impl AgentRunner for Agent`, so `krusta-server` can serve agents.

use std::sync::Arc;

use async_trait::async_trait;
use futures_core::stream::BoxStream;
use krusta_core::Result;
use krusta_core::event::RunEvent;
use krusta_core::id::AgentId;
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_core::tool::ToolSpec;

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

    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        let RunInput {
            run_id,
            thread_id,
            resource_id,
            messages,
            context,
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
        if let Err(err) = state.load_history().await {
            end_trace(state.tracer(), Some(SpanError::Run(&err))).await;
            return Err(err);
        }
        Ok(Box::pin(AgentStream::new(run_id, Ok(state))))
    }
}
