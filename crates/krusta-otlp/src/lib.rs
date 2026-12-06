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
//! - No retries: a failed export returns its error at once, as the [`TraceExporter`]
//!   contract asks, and the agent ignores it (tracing never fails a run). Each request is
//!   bounded by the [timeout](OtlpExporterBuilder::timeout) and the
//!   [connect timeout](OtlpExporterBuilder::connect_timeout).
//! - The response body is not read, so a misbehaving collector cannot make the exporter
//!   buffer an unbounded body.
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

    /// The traces endpoint spans are sent to.
    pub fn endpoint(&self) -> &str {
        self.endpoint.as_str()
    }
}

impl fmt::Debug for OtlpExporter {
    /// Shows the endpoint and resource, never the headers (they may hold keys).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let resource: Vec<&str> = self.resource.iter().map(KeyValue::key).collect();
        f.debug_struct("OtlpExporter")
            .field("endpoint", &self.endpoint.as_str())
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
        if status.is_success() {
            Ok(())
        } else {
            Err(status_error(status))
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

/// A response with a non-2xx status.
fn status_error(status: StatusCode) -> Error {
    let message = format!("OTLP endpoint returned {status}");
    match status.as_u16() {
        401 | 403 => Error::unauthorized(message),
        429 => Error::rate_limited(message),
        _ => Error::new(ErrorCode::Backend, message),
    }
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
    }
}
