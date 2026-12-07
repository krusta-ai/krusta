//! [`RigModel`]: a Rig completion model behind Krusta's `ModelProvider`.

use futures_util::StreamExt;
use futures_util::stream::{self, BoxStream};
use krusta_core::Result;
use krusta_core::connector::{ModelEvent, ModelInfo, ModelProvider, ModelRequest, ModelResponse};
use rig_core::DynModel;
use rig_core::operation::Completion;
use rig_core::streaming::CompletionStream;

use crate::convert;

/// Any Rig completion model, used as a Krusta [`ModelProvider`].
///
/// Build one with the constructors in [`providers`](crate::providers), or wrap any Rig
/// model with [`RigModel::new`]. Clones share the model.
///
/// What is sent and returned:
///
/// - `system` becomes the first system message; every [`ContentPart`] Rig can carry is
///   sent (text, images by URL or base64, tool calls, tool results with `is_error`,
///   reasoning). A part that cannot be sent in its message's role is `invalid_input`; one
///   this adapter does not know is `unsupported`. Nothing is dropped silently.
/// - `settings.stop` is sent through Rig's portable stop option. A provider API without
///   stop sequences (OpenAI's Responses API) fails the call with `unsupported` instead of
///   sending it without them.
/// - Provider failures keep their kind: rejected credentials are `unauthorized`, HTTP 429
///   is `rate_limited`, timeouts are `timeout`, transient failures are `backend`
///   (retryable), anything else the provider got wrong is `model`.
///
/// [`ContentPart`]: krusta_core::message::ContentPart
#[derive(Clone)]
pub struct RigModel {
    model: DynModel<Completion>,
    info: ModelInfo,
}

impl RigModel {
    /// Wraps a Rig model. `info` is what traces report (`gen_ai.provider.name`, model id).
    ///
    /// This is how OpenAI-compatible endpoints are added: build the Rig model, then wrap it.
    ///
    /// ```
    /// use krusta_core::connector::{ModelInfo, ModelProvider};
    /// use krusta_model_rig::RigModel;
    /// use krusta_model_rig::transport::{self, HttpLimits};
    /// use rig_core::providers::openai::OpenAIConfig;
    ///
    /// // `connect` to the crate's bounded transport, not `client()` (no timeout).
    /// let chat = OpenAIConfig::new("api-key")
    ///     .with_base_url("https://gateway.example.com/v1")
    ///     .connect(transport::http_client(HttpLimits::default())?)
    ///     .chat("my-model");
    /// let model = RigModel::new(
    ///     chat,
    ///     ModelInfo {
    ///         provider: "openai".into(),
    ///         model: "my-model".into(),
    ///     },
    /// );
    /// assert_eq!(model.info().model, "my-model");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn new(model: impl Into<DynModel<Completion>>, info: ModelInfo) -> Self {
        Self {
            model: model.into(),
            info,
        }
    }
}

impl std::fmt::Debug for RigModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RigModel")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

#[krusta_core::async_trait]
impl ModelProvider for RigModel {
    fn info(&self) -> ModelInfo {
        self.info.clone()
    }

    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
        let request = convert::to_rig_request(request)?;
        let response = self
            .model
            .call(request)
            .await
            .map_err(convert::from_provider_error)?;
        convert::from_rig_response(response)
    }

    /// Streams the answer as the provider sends it. Tool calls arrive whole; the stream
    /// ends with one [`ModelEvent::Finish`], or with an error and no `Finish`.
    async fn stream(
        &self,
        request: &ModelRequest,
    ) -> Result<BoxStream<'static, Result<ModelEvent>>> {
        let request = convert::to_rig_request(request)?;
        let rig_stream = self
            .model
            .stream(request)
            .map_err(convert::from_provider_error)?;
        Ok(events(rig_stream))
    }
}

/// Where a Krusta stream over a Rig stream is.
enum State {
    /// Reading the provider's events.
    Reading(Box<CompletionStream>),
    /// The `Finish` event or the error was yielded.
    Done,
}

/// The Krusta events of a Rig completion stream: fragments as they arrive, whole tool
/// calls, then the `Finish` Rig's folded response reports. An error ends the stream.
fn events(rig_stream: CompletionStream) -> BoxStream<'static, Result<ModelEvent>> {
    stream::unfold(State::Reading(Box::new(rig_stream)), |state| async move {
        let State::Reading(mut rig_stream) = state else {
            return None;
        };
        loop {
            match rig_stream.next().await {
                Some(Ok(item)) => match convert::from_stream_item(item) {
                    Ok(Some(event)) => return Some((Ok(event), State::Reading(rig_stream))),
                    Ok(None) => {}
                    Err(err) => return Some((Err(err), State::Done)),
                },
                Some(Err(err)) => {
                    return Some((Err(convert::from_provider_error(err)), State::Done));
                }
                None => {
                    let finish = rig_stream
                        .finish()
                        .await
                        .map_err(convert::from_provider_error)
                        .and_then(|response| convert::finish_event(&response));
                    return Some((finish, State::Done));
                }
            }
        }
    })
    .boxed()
}

#[cfg(test)]
mod tests;
