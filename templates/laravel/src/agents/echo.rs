//! A model that repeats the user's last message, word by word, so the app runs without an
//! API key. Set `KRUSTA_MODEL` to a real model for real answers.

use futures_util::stream::{self, BoxStream, StreamExt};
use krusta::connector::{FinishReason, ModelEvent, ModelInfo, ModelRequest, ModelResponse};
use krusta::prelude::*;
use krusta::run::Usage;

/// Repeats the text of the user's last message.
#[derive(Debug, Clone, Copy, Default)]
pub struct Echo;

impl Echo {
    fn answer(request: &ModelRequest) -> String {
        request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == Role::User)
            .map(Message::text)
            .unwrap_or_default()
    }

    fn usage(answer: &str) -> Usage {
        let words = u64::try_from(answer.split_whitespace().count()).unwrap_or(u64::MAX);
        Usage {
            input_tokens: words,
            output_tokens: words,
        }
    }
}

#[async_trait]
impl ModelProvider for Echo {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "echo".into(),
            model: "echo".into(),
        }
    }

    async fn generate(&self, request: &ModelRequest) -> krusta::Result<ModelResponse> {
        let answer = Self::answer(request);
        Ok(ModelResponse {
            usage: Self::usage(&answer),
            message: Message::assistant(answer),
            finish_reason: FinishReason::Stop,
        })
    }

    /// One text delta per word, the way a real model streams its answer.
    async fn stream(&self, request: &ModelRequest) -> krusta::Result<BoxStream<'static, krusta::Result<ModelEvent>>> {
        let answer = Self::answer(request);
        let usage = Self::usage(&answer);
        let deltas: Vec<_> = answer
            .split_inclusive(' ')
            .map(|word| Ok(ModelEvent::TextDelta { text: word.to_owned() }))
            .collect();
        let finish = ModelEvent::Finish {
            finish_reason: FinishReason::Stop,
            usage,
        };
        Ok(stream::iter(deltas).chain(stream::once(async { Ok(finish) })).boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(text: &str) -> ModelRequest {
        ModelRequest {
            system: None,
            messages: vec![Message::user(text)],
            tools: Vec::new(),
            output_schema: None,
            settings: Default::default(),
        }
    }

    #[tokio::test]
    async fn streams_the_users_words_back() {
        let events: Vec<_> = Echo.stream(&request("hello there")).await.unwrap().collect().await;
        let text: String = events
            .iter()
            .filter_map(|event| match event {
                Ok(ModelEvent::TextDelta { text }) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "hello there");
        assert!(matches!(events.last(), Some(Ok(ModelEvent::Finish { .. }))));
    }
}
