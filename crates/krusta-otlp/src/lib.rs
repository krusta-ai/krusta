//! OTLP trace exporter for Krusta: sends agent spans to any OpenTelemetry backend.
//!
//! [`OtlpExporter`] implements [`TraceExporter`] over OTLP/HTTP with JSON bodies
//! (`POST <endpoint>` with an `ExportTraceServiceRequest`, `content-type:
//! application/json`), which every OpenTelemetry Collector and most tracing backends
//! accept. Spans keep their attributes, including the OpenTelemetry GenAI semantic
//! conventions (`gen_ai.*`) that Krusta's agent writes, so GenAI-aware backends show model
//! calls, token usage and tool calls without extra mapping.
//!
//! Configure it in code with [`OtlpExporter::builder`] or from the standard
//! `OTEL_EXPORTER_OTLP_*` variables with [`OtlpExporterBuilder::from_env`]; see
//! [`OtlpExporterBuilder`] for every setting and its default.
//!
//! # Example
//!
//! ```no_run
//! use std::sync::Arc;
//! use krusta_core::connector::TraceExporter;
//! use krusta_otlp::OtlpExporter;
//!
//! // Reads OTEL_EXPORTER_OTLP_ENDPOINT, OTEL_EXPORTER_OTLP_HEADERS, OTEL_SERVICE_NAME, ...
//! let exporter: Arc<dyn TraceExporter> = Arc::new(OtlpExporter::from_env()?);
//! // Then hand it to an agent: `Agent::builder("support").model(model).traces(exporter)`.
//! # Ok::<(), krusta_core::Error>(())
//! ```
//!
//! # Export behaviour
//!
//! - One request per [`export`](TraceExporter::export) call, with every span of the batch
//!   under one resource. An empty batch sends nothing.
//! - No retries, on purpose: the agent awaits the export at the end of each run (RFC 0004,
//!   Tracing), so a retry with backoff would delay every run while the collector is down.
//!   The OTLP exporter specification asks for retries of transient errors; a background
//!   batching exporter that retries can wrap this one later. A failed export returns its
//!   error at once, and the agent ignores it (tracing never fails a run). Each request is
//!   bounded by the [timeout](OtlpExporterBuilder::timeout) and the
//!   [connect timeout](OtlpExporterBuilder::connect_timeout).
//! - At most 64 KiB of the response body is read (and discarded), so the connection can be
//!   reused and a misbehaving collector cannot make the exporter buffer an unbounded body.
//! - Redirects are not followed: a redirected `POST` would turn into a `GET`.
//! - Requests carry `user-agent: krusta-otlp/<version>`.
//! - HTTP errors: 401 and 403 give `unauthorized`, 429 gives `rate_limited`, any other
//!   non-2xx status and network errors give `backend`, and an expired timeout gives
//!   `timeout`.
//!
//! HTTPS uses `rustls` with the operating system's certificate store (no OpenSSL).

use std::fmt;

use async_trait::async_trait;
use krusta_core::connector::TraceExporter;
use krusta_core::trace::SpanRecord;
use krusta_core::{Error, ErrorCode, Result};
use reqwest::{StatusCode, Url};

mod config;
mod encode;

pub use config::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_ENDPOINT, DEFAULT_SERVICE_NAME, DEFAULT_TIMEOUT,
    OtlpExporterBuilder,
};
use encode::KeyValue;

/// Exports Krusta spans to an OTLP/HTTP endpoint, with JSON bodies. Cheap to share behind
/// an `Arc`; see the [crate docs](crate) for the export behaviour.
pub struct OtlpExporter {
    http: reqwest::Client,
    endpoint: Url,
    resource: Vec<KeyValue>,
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<OtlpExporter>();
    assert_send_sync::<OtlpExporterBuilder>();
};

impl OtlpExporter {
    /// A builder with the defaults: [`DEFAULT_ENDPOINT`], no headers, [`DEFAULT_TIMEOUT`].
    pub fn builder() -> OtlpExporterBuilder {
        OtlpExporterBuilder::default()
    }

    /// An exporter configured from the `OTEL_*` environment variables; shorthand for
    /// [`OtlpExporterBuilder::from_env`] followed by [`build`](OtlpExporterBuilder::build).
    pub fn from_env() -> Result<Self> {
        OtlpExporterBuilder::from_env()?.build()
    }

    pub(crate) fn new(http: reqwest::Client, endpoint: Url, resource: Vec<KeyValue>) -> Self {
        Self {
            http,
            endpoint,
            resource,
        }
    }

    /// The traces endpoint spans are sent to, in full: user info, query string and fragment included,
    /// which may hold keys (`Debug` leaves them out).
    pub fn endpoint(&self) -> &str {
        self.endpoint.as_str()
    }
}

impl fmt::Debug for OtlpExporter {
    /// Shows the endpoint and resource, never the headers (they may hold keys).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let resource: Vec<&str> = self.resource.iter().map(KeyValue::key).collect();
        f.debug_struct("OtlpExporter")
            .field("endpoint", &redacted_url(&self.endpoint))
            .field("resource_keys", &resource)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl TraceExporter for OtlpExporter {
    async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
        if spans.is_empty() {
            return Ok(());
        }
        let body = serde_json::to_vec(&encode::export_request(&self.resource, spans))
            .map_err(|err| Error::internal("cannot encode spans as OTLP JSON").with_source(err))?;
        let response = self
            .http
            .post(self.endpoint.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(transport_error)?;
        let status = response.status();
        drain(response).await;
        if status.is_success() {
            Ok(())
        } else {
            Err(status_error(status))
        }
    }
}

/// Largest part of a response body read before the connection is released.
const MAX_DRAINED_BYTES: usize = 64 * 1024;

/// Reads and discards up to [`MAX_DRAINED_BYTES`] of the body, so a small response frees
/// its connection for reuse. The body carries nothing the exporter uses, so read errors are
/// ignored.
async fn drain(mut response: reqwest::Response) {
    let mut read = 0;
    while read < MAX_DRAINED_BYTES {
        match response.chunk().await {
            Ok(Some(chunk)) => read += chunk.len(),
            Ok(None) | Err(_) => break,
        }
    }
}

/// A request that did not get a response.
fn transport_error(error: reqwest::Error) -> Error {
    let code = if error.is_timeout() {
        ErrorCode::Timeout
    } else {
        ErrorCode::Backend
    };
    // `without_url`: the error's message stays free of the endpoint's query string.
    let error = error.without_url();
    Error::new(code, format!("OTLP export failed: {error}")).with_source(error)
}

/// A response with a non-2xx status. A 400 means the collector rejected the payload, which
/// OTLP says must not be retried; it is still `backend`, since the fault is neither the
/// caller's input nor a timeout, and nothing in Krusta retries exports.
fn status_error(status: StatusCode) -> Error {
    let message = format!("OTLP endpoint returned {status}");
    match status.as_u16() {
        401 | 403 => Error::unauthorized(message),
        429 => Error::rate_limited(message),
        _ => Error::new(ErrorCode::Backend, message),
    }
}

/// `url` without user info, query string and fragment, the parts that can hold keys.
pub(crate) fn redacted_url(url: &Url) -> String {
    let mut url = url.clone();
    // Both only fail for URLs that cannot have user info, which then have none to remove.
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_codes_map_to_error_codes() {
        let code = |status: u16| status_error(StatusCode::from_u16(status).unwrap()).code();
        assert_eq!(code(401), ErrorCode::Unauthorized);
        assert_eq!(code(403), ErrorCode::Unauthorized);
        assert_eq!(code(429), ErrorCode::RateLimited);
        assert_eq!(code(400), ErrorCode::Backend);
        assert_eq!(code(503), ErrorCode::Backend);
    }

    #[test]
    fn debug_shows_no_headers() {
        let exporter = OtlpExporter::builder()
            .header("authorization", "Bearer secret")
            .build()
            .unwrap();
        let shown = format!("{exporter:?}");
        assert!(shown.contains(DEFAULT_ENDPOINT), "{shown}");
        assert!(!shown.contains("secret"), "{shown}");
        let exporter = OtlpExporter::builder()
            .endpoint("https://h/v1/traces?api_key=secret")
            .build()
            .unwrap();
        assert!(!format!("{exporter:?}").contains("secret"));
        let exporter = OtlpExporter::builder()
            .endpoint("https://user:secret@h/v1/traces")
            .build()
            .unwrap();
        assert!(!format!("{exporter:?}").contains("secret"));
    }
}
