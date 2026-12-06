//! The app's agents and the `Krusta` service that serves them.

mod echo;
mod tools;

use std::sync::Arc;

use krusta::history::Memory;
use krusta::models::providers;
use krusta::prelude::*;
use krusta::server::Server;
use krusta_laravel::{Krusta, LaravelStore};
use laravel::config::Section;
use laravel::container::singleton;

pub use echo::Echo;
pub use tools::SendFeedback;

use crate::config::krusta::Krusta as KrustaConfig;

/// The id of the chat page's agent.
pub const ASSISTANT: &str = "assistant";

/// What the assistant is told before every conversation. Edit it to give your agent its job.
const INSTRUCTIONS: &str = "You are a helpful assistant inside a Laravel Rust app. \
Answer briefly and in the language of the user.";

/// The `Krusta` service: the agents, on a store in the app's own database.
///
/// Built the first time a request needs it, so `laravel migrate` and other commands run
/// without model credentials.
#[singleton]
async fn krusta(config: Section<KrustaConfig>) -> laravel::Result<Krusta> {
    let store = Arc::new(LaravelStore::default_connection()?);
    let model = model(&config.model)?;
    let server = Server::builder()
        .agent(Arc::new(assistant(model, Memory::new(store.clone()))?))
        .store(store);
    Ok(Krusta::new(server)?)
}

/// The chat page's agent. Add tools here with `.tool(...)`; `.require_approval(name)` makes
/// the run wait until the user approves each call of that tool on the chat page.
fn assistant(model: Arc<dyn ModelProvider>, memory: Memory) -> krusta::Result<Agent> {
    Agent::builder(ASSISTANT)
        .description("Answers the questions of the app's users.")
        .model_arc(model)
        .instructions(INSTRUCTIONS)
        .memory(memory)
        .tool(SendFeedback)
        .require_approval("send_feedback")
        .build()
}

/// The model named by `KRUSTA_MODEL`: `echo`, or `<provider>/<model>` with the provider's
/// API key in the environment (for example `ANTHROPIC_API_KEY`).
fn model(name: &str) -> krusta::Result<Arc<dyn ModelProvider>> {
    if name == "echo" {
        return Ok(Arc::new(Echo));
    }
    let (provider, model) = name.split_once('/').ok_or_else(|| {
        Error::invalid_input(format!(
            "KRUSTA_MODEL `{name}` must be `echo` or `<provider>/<model>`, \
             for example `anthropic/claude-sonnet-5-5`"
        ))
    })?;
    let info = krusta::connector::ModelInfo {
        provider: provider.to_owned(),
        model: model.to_owned(),
    };
    Ok(Arc::new(providers::from_env(&info)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn echo_needs_no_key() {
        assert_eq!(
            model("echo").map(|model| model.info().provider).ok(),
            Some("echo".into())
        );
    }

    #[test]
    fn a_model_without_a_provider_is_invalid() {
        let error = model("claude-sonnet-5-5").err().map(|error| error.code());
        assert_eq!(error, Some(ErrorCode::InvalidInput));
    }
}
