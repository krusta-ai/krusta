//! Conformance suite for [`ModelProvider`].
//!
//! The checks send one short prompt ([`request`]) and need a backend that answers it: a
//! real model, or a fake that returns a canned answer. They check the shape of the answer,
//! never its wording.

use futures_util::StreamExt;
use krusta_core::Result;
use krusta_core::connector::{ModelEvent, ModelProvider, ModelRequest, ModelSettings};
use krusta_core::message::{Message, Role};

/// Runs every check against fresh providers from `make`.
pub async fn run_all<M: ModelProvider, F: Fn() -> M>(make: F) {
    info_names_the_model(&make());
    generate_answers_as_assistant(make()).await;
    stream_ends_with_one_finish(make()).await;
}

/// The prompt every check sends: one user turn, no tools, provider default settings.
pub fn request() -> ModelRequest {
    ModelRequest {
        system: None,
        messages: vec![Message::user("Say hello.")],
        tools: Vec::new(),
        output_schema: None,
        settings: ModelSettings::default(),
    }
}

/// Checks the items of one stream against the [`ModelProvider::stream`] contract: the stream
/// is not empty, and it ends either with exactly one [`ModelEvent::Finish`] or with exactly
/// one `Err` item and no `Finish`. Nothing follows either.
///
/// Backends call it on streams they make fail, which [`run_all`] cannot provoke.
pub fn assert_stream_contract(events: &[Result<ModelEvent>]) {
    let Some((last, before)) = events.split_last() else {
        panic!("the stream ended without a Finish or an error");
    };
    for (i, event) in before.iter().enumerate() {
        match event {
            Ok(ModelEvent::Finish { .. }) => {
                panic!("Finish at {i} is not the last item: {events:?}")
            }
            Err(err) => panic!("error at {i} is not the last item ({err}): {events:?}"),
            Ok(_) => {}
        }
    }
    assert!(
        matches!(last, Ok(ModelEvent::Finish { .. }) | Err(_)),
        "the stream ended without a Finish or an error: {events:?}"
    );
}

/// `info` names a provider and a model.
pub fn info_names_the_model(model: &impl ModelProvider) {
    let info = model.info();
    assert!(!info.provider.is_empty(), "empty provider name");
    assert!(!info.model.is_empty(), "empty model id");
}

/// `generate` returns an assistant message with text.
pub async fn generate_answers_as_assistant(model: impl ModelProvider) {
    let response = model.generate(&request()).await.expect("generate");
    assert_eq!(response.message.role, Role::Assistant);
    assert!(
        !response.message.text().is_empty(),
        "no text in the answer: {response:?}"
    );
}

/// A successful stream has text and ends with exactly one `Finish`, its last item.
pub async fn stream_ends_with_one_finish(model: impl ModelProvider) {
    let events: Vec<Result<ModelEvent>> = model
        .stream(&request())
        .await
        .expect("stream")
        .collect()
        .await;
    assert_stream_contract(&events);
    assert!(
        matches!(events.last(), Some(Ok(ModelEvent::Finish { .. }))),
        "the stream failed: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|event| matches!(event, Ok(ModelEvent::TextDelta { text }) if !text.is_empty())),
        "no text in the stream: {events:?}"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::stream::{self, BoxStream};
    use krusta_core::connector::{FinishReason, ModelInfo, ModelResponse};
    use krusta_core::run::Usage;
    use krusta_core::{Error, async_trait};

    fn finish() -> ModelEvent {
        ModelEvent::Finish {
            finish_reason: FinishReason::Stop,
            usage: Usage::default(),
        }
    }

    fn text(text: &str) -> ModelEvent {
        ModelEvent::TextDelta { text: text.into() }
    }

    /// Answers "Hello." and streams with the default replay of `generate`.
    struct Hello;

    #[async_trait]
    impl ModelProvider for Hello {
        fn info(&self) -> ModelInfo {
            ModelInfo {
                provider: "test".into(),
                model: "hello".into(),
            }
        }

        async fn generate(&self, _request: &ModelRequest) -> Result<ModelResponse> {
            Ok(ModelResponse {
                message: Message::new(
                    Role::Assistant,
                    vec![krusta_core::message::ContentPart::text("Hello.")],
                ),
                finish_reason: FinishReason::Stop,
                usage: Usage::default(),
            })
        }
    }

    /// Like [`Hello`], but its stream sends text after the `Finish`.
    struct TextAfterFinish;

    #[async_trait]
    impl ModelProvider for TextAfterFinish {
        fn info(&self) -> ModelInfo {
            Hello.info()
        }

        async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
            Hello.generate(request).await
        }

        async fn stream(
            &self,
            _request: &ModelRequest,
        ) -> Result<BoxStream<'static, Result<ModelEvent>>> {
            Ok(stream::iter([Ok(text("Hi")), Ok(finish()), Ok(text("!"))]).boxed())
        }
    }

    /// Fails every call.
    struct Overloaded;

    #[async_trait]
    impl ModelProvider for Overloaded {
        fn info(&self) -> ModelInfo {
            Hello.info()
        }

        async fn generate(&self, _request: &ModelRequest) -> Result<ModelResponse> {
            Err(Error::backend("overloaded"))
        }
    }

    #[tokio::test]
    #[should_panic(expected = "generate: ")]
    async fn a_failed_call_is_named() {
        generate_answers_as_assistant(Overloaded).await;
    }

    #[tokio::test]
    async fn a_conforming_provider_passes() {
        run_all(|| Hello).await;
    }

    #[tokio::test]
    #[should_panic(expected = "is not the last item")]
    async fn text_after_finish_fails() {
        run_all(|| TextAfterFinish).await;
    }

    #[test]
    fn a_stream_may_end_with_one_error_instead_of_finish() {
        assert_stream_contract(&[Ok(text("Hi")), Err(Error::backend("overloaded"))]);
    }

    #[test]
    #[should_panic(expected = "error at 0 is not the last item")]
    fn nothing_follows_an_error() {
        assert_stream_contract(&[Err(Error::backend("overloaded")), Ok(finish())]);
    }

    #[test]
    #[should_panic(expected = "without a Finish or an error")]
    fn a_stream_needs_an_end() {
        assert_stream_contract(&[Ok(text("Hi"))]);
    }

    #[test]
    #[should_panic(expected = "without a Finish or an error")]
    fn an_empty_stream_fails() {
        assert_stream_contract(&[]);
    }
}
