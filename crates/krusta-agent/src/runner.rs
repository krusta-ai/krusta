//! `impl AgentRunner for Agent`, so `krusta-server` can serve agents.

use std::sync::Arc;

use async_trait::async_trait;
use futures_core::stream::BoxStream;
use krusta_core::Result;
use krusta_core::event::RunEvent;
use krusta_core::id::AgentId;
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_core::tool::ToolSpec;

use crate::agent::Agent;
use crate::input::AgentInput;
use crate::options::GenerateOptions;
use crate::run_loop::RunState;
use crate::stream::AgentStream;

/// Runs the agent for a server.
///
/// `start` validates the input (it fails with `invalid_input` for an empty message list)
/// and returns an [`AgentStream`], so the events follow the runner contract.
///
/// The agent has no memory yet, so it does **not** persist messages to the thread: until
/// the memory integration lands, `thread_id` and `resource_id` only reach the tools.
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
        let state = RunState::new(
            Arc::clone(self.config()),
            run_id.clone(),
            AgentInput::new(messages),
            options,
            None,
        )?;
        Ok(Box::pin(AgentStream::new(run_id, Ok(state))))
    }
}
