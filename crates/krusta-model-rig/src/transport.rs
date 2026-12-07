//! The HTTP transport every model of this crate sends through, and its limits.
//!
//! Every constructor of this crate sends through Rig's process-wide reqwest client (one
//! connection pool, Rig's redirect handling), bounded by [`HttpLimits::default()`]:
//!
//! | Call | Bound | Default | Error past it |
//! |---|---|---|---|
//! | unary (`generate`, `embed`) | the whole exchange: connecting, the reply's head and its body | [`DEFAULT_REQUEST_TIMEOUT`] (10 minutes) | `timeout` |
//! | unary (`generate`, `embed`) | the reply's body | [`DEFAULT_MAX_RESPONSE_BYTES`] (64 MiB) | `model` |
//! | streamed (`stream`) | no event, from the send (connecting included) or between two | Rig's `STREAM_IDLE_TIMEOUT` (5 minutes) | `timeout` |
//! | streamed (`stream`) | one event | Rig's `FRAME_LIMIT` (64 MiB) | `model` |
//!
//! A streamed reply has no total timeout: a long answer that keeps sending is never cut.
//!
//! To change the limits, pass [`HttpLimits`] to [`Foundry::with_http_limits`],
//! [`WorkersAiBuilder::http_limits`] or [`AiGatewayBuilder::http_limits`]. For the
//! providers in [`providers`](crate::providers) and [`RigEmbedding`](crate::RigEmbedding),
//! connect the Rig client to [`http_client()`] and wrap the model:
//!
//! ```
//! use std::num::NonZeroUsize;
//! use std::time::Duration;
//!
//! use krusta_core::connector::{ModelInfo, ModelProvider};
//! use krusta_model_rig::RigModel;
//! use krusta_model_rig::transport::{self, HttpLimits};
//! use rig_core::providers::anthropic::AnthropicConfig;
//!
//! let limits = HttpLimits::new(Duration::from_secs(120), NonZeroUsize::new(8 << 20).unwrap())?;
//! let client = AnthropicConfig::new("sk-ant-...").connect(transport::http_client(limits)?);
//! let model = RigModel::new(
//!     client.completion("claude-sonnet-4-6"),
//!     ModelInfo { provider: "anthropic".into(), model: "claude-sonnet-4-6".into() },
//! );
//! assert_eq!(model.info().model, "claude-sonnet-4-6");
//! # Ok::<(), krusta_core::Error>(())
//! ```
//!
//! [`Foundry::with_http_limits`]: crate::foundry::Foundry::with_http_limits
//! [`WorkersAiBuilder::http_limits`]: crate::cloudflare::WorkersAiBuilder::http_limits
//! [`AiGatewayBuilder::http_limits`]: crate::cloudflare::AiGatewayBuilder::http_limits

use std::num::NonZeroUsize;
use std::time::Duration;

use futures_util::StreamExt;
use krusta_core::{Error, Result};
use rig_core::catalog::Transport;
use rig_core::http_client::{
    self, BoxedStream, Bytes, DynHttpClient, HeaderMap, HttpClientExt, LazyBody, MultipartForm,
    Request, Response, StreamingResponse,
};
use rig_core::wasm_compat::WasmCompatSend;

/// How long a unary call may take by default, from the send to the last byte of the
/// reply: 10 minutes, the default of the official Anthropic and OpenAI SDKs, so a model
/// that reasons at length still answers.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(600);

/// The longest [`HttpLimits::request_timeout`] accepted: one day.
pub const MAX_REQUEST_TIMEOUT: Duration = Duration::from_hours(24);

/// The largest unary reply body read by default: 64 MiB, Rig's own limit on one streamed
/// event, far above any chat reply and room for a large embedding batch.
pub const DEFAULT_MAX_RESPONSE_BYTES: NonZeroUsize = match NonZeroUsize::new(64 << 20) {
    Some(bytes) => bytes,
    None => NonZeroUsize::MIN,
};

/// Limits on the HTTP calls of a model. See the [module docs](self) for what each bounds.
///
/// ```
/// use std::num::NonZeroUsize;
/// use std::time::Duration;
///
/// use krusta_core::ErrorCode;
/// use krusta_model_rig::transport::{DEFAULT_REQUEST_TIMEOUT, HttpLimits};
///
/// assert_eq!(HttpLimits::default().request_timeout(), DEFAULT_REQUEST_TIMEOUT);
/// let zero = HttpLimits::new(Duration::ZERO, NonZeroUsize::MIN).unwrap_err();
/// assert_eq!(zero.code(), ErrorCode::InvalidInput);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpLimits {
    request_timeout: Duration,
    max_response_bytes: NonZeroUsize,
}

impl HttpLimits {
    /// Limits with a unary call taking at most `request_timeout` and reading at most
    /// `max_response_bytes` of reply body.
    ///
    /// # Errors
    ///
    /// `invalid_input` when `request_timeout` is zero or longer than
    /// [`MAX_REQUEST_TIMEOUT`].
    pub fn new(request_timeout: Duration, max_response_bytes: NonZeroUsize) -> Result<Self> {
        if request_timeout.is_zero() {
            return Err(Error::invalid_input("the request timeout must not be zero"));
        }
        if request_timeout > MAX_REQUEST_TIMEOUT {
            return Err(Error::invalid_input(format!(
                "the request timeout must be at most {MAX_REQUEST_TIMEOUT:?}"
            )));
        }
        Ok(Self {
            request_timeout,
            max_response_bytes,
        })
    }

    /// How long a unary call may take, from the send to the last byte of the reply.
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// The largest unary reply body read.
    pub fn max_response_bytes(&self) -> NonZeroUsize {
        self.max_response_bytes
    }
}

impl Default for HttpLimits {
    /// [`DEFAULT_REQUEST_TIMEOUT`] and [`DEFAULT_MAX_RESPONSE_BYTES`].
    fn default() -> Self {
        Self {
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }
}

/// Rig's process-wide reqwest client bounded by `limits`, for a Rig provider
/// configuration's `connect`. Clones share the connection pool.
///
/// # Errors
///
/// `unsupported` when rig-core is built without its `reqwest` feature.
pub fn http_client(limits: HttpLimits) -> Result<DynHttpClient> {
    Ok(bounded(rig_shared()?, limits))
}

/// Rig's process-wide reqwest client, unbounded.
fn rig_shared() -> Result<DynHttpClient> {
    Transport::default()
        .shared()
        .ok_or_else(|| Error::unsupported("no HTTP client: rig-core's `reqwest` feature is off"))
}

/// `inner` bounded by `limits`.
fn bounded(inner: DynHttpClient, limits: HttpLimits) -> DynHttpClient {
    DynHttpClient::new(Bounded { inner, limits })
}

/// A transport whose unary calls are timed and whose unary bodies are capped.
#[derive(Clone)]
struct Bounded {
    inner: DynHttpClient,
    limits: HttpLimits,
}

impl HttpClientExt for Bounded {
    /// Sent as a stream so the body is counted while it is read, then handed to Rig whole.
    fn send(
        &self,
        req: Request<Bytes>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + WasmCompatSend + 'static
    {
        let inner = self.inner.clone();
        let limits = self.limits;
        within(limits.request_timeout, async move {
            let (parts, body) = inner.send_streaming(req).await?.into_parts();
            let body = read_capped(&parts.headers, body, limits.max_response_bytes).await?;
            Ok(Response::from_parts(parts, ready(body)))
        })
    }

    /// The body is checked against the cap once read: a multipart reply cannot be streamed.
    fn send_multipart(
        &self,
        req: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + WasmCompatSend + 'static
    {
        let sending = self.inner.send_multipart(req);
        let limits = self.limits;
        within(limits.request_timeout, async move {
            let (parts, body) = sending.await?.into_parts();
            let max = limits.max_response_bytes;
            check_length(&parts.headers, max)?;
            let body = body.await?;
            if body.len() > max.get() {
                return Err(too_large(max));
            }
            Ok(Response::from_parts(parts, ready(body)))
        })
    }

    /// Unchanged: Rig times a stream itself and caps each of its events.
    fn send_streaming(
        &self,
        req: Request<Bytes>,
    ) -> impl Future<Output = http_client::Result<StreamingResponse>> + WasmCompatSend {
        self.inner.send_streaming(req)
    }
}

/// `exchange`, failing with Krusta's `timeout` when it takes longer than `limit`.
async fn within<T>(
    limit: Duration,
    exchange: impl Future<Output = http_client::Result<T>>,
) -> http_client::Result<T> {
    rig_core::wasm_compat::timeout(limit, exchange)
        .await
        .unwrap_or_else(|_| {
            Err(http_client::Error::transient(Error::timeout(format!(
                "the provider sent no complete reply within {limit:?}"
            ))))
        })
}

/// A body already read.
fn ready(body: Bytes) -> LazyBody {
    Box::pin(async move { Ok(body) })
}

/// The whole of `body`, or Krusta's `model` error once it passes `max` bytes.
async fn read_capped(
    headers: &HeaderMap,
    mut body: BoxedStream,
    max: NonZeroUsize,
) -> http_client::Result<Bytes> {
    check_length(headers, max)?;
    let mut read = Vec::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        if read.len().saturating_add(chunk.len()) > max.get() {
            return Err(too_large(max));
        }
        read.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(read))
}

/// Krusta's `model` error when the reply announces a body over `max` bytes.
fn check_length(headers: &HeaderMap, max: NonZeroUsize) -> http_client::Result<()> {
    let announced = headers
        .get("content-length")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    match announced {
        Some(length) if length > u64::try_from(max.get()).unwrap_or(u64::MAX) => {
            Err(too_large(max))
        }
        _ => Ok(()),
    }
}

fn too_large(max: NonZeroUsize) -> http_client::Error {
    http_client::Error::permanent(Error::model(format!(
        "the provider's reply is larger than {max} bytes"
    )))
}

#[cfg(test)]
mod tests;
