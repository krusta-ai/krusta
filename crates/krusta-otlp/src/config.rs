//! [`OtlpExporterBuilder`]: settings of an [`OtlpExporter`](crate::OtlpExporter), set in
//! code or read from the standard `OTEL_*` environment variables.

use std::fmt;
use std::time::Duration;

use krusta_core::{Error, Result};
use reqwest::Url;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::redirect::Policy;

use crate::OtlpExporter;
use crate::encode::KeyValue;

/// Traces endpoint used when none is configured: a collector on this machine.
pub const DEFAULT_ENDPOINT: &str = "http://localhost:4318/v1/traces";
/// Default timeout of one export request (`OTEL_EXPORTER_OTLP_TIMEOUT`'s default).
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default timeout to open a connection to the collector.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// `service.name` used when none is configured, as the OpenTelemetry SDKs do.
pub const DEFAULT_SERVICE_NAME: &str = "unknown_service";

/// Path of the traces signal, appended to a base endpoint (`OTEL_EXPORTER_OTLP_ENDPOINT`).
const TRACES_PATH: &str = "v1/traces";
/// The only protocol this exporter speaks.
const PROTOCOL_HTTP_JSON: &str = "http/json";

/// Builds an [`OtlpExporter`]. Created by [`OtlpExporter::builder`] (defaults) or
/// [`OtlpExporterBuilder::from_env`].
///
/// | Setting | Default | Environment variable |
/// |---|---|---|
/// | [`endpoint`](Self::endpoint) | [`DEFAULT_ENDPOINT`] | `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, or `OTEL_EXPORTER_OTLP_ENDPOINT` + `/v1/traces` |
/// | [`header`](Self::header) | none | `OTEL_EXPORTER_OTLP_TRACES_HEADERS`, or `OTEL_EXPORTER_OTLP_HEADERS` |
/// | [`timeout`](Self::timeout) | [`DEFAULT_TIMEOUT`] (10 s) | `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT`, or `OTEL_EXPORTER_OTLP_TIMEOUT` (milliseconds) |
/// | [`connect_timeout`](Self::connect_timeout) | [`DEFAULT_CONNECT_TIMEOUT`] (2 s) | none |
/// | [`service_name`](Self::service_name) | [`DEFAULT_SERVICE_NAME`] | `OTEL_SERVICE_NAME` |
/// | [`resource_attribute`](Self::resource_attribute) | none | `OTEL_RESOURCE_ATTRIBUTES` |
///
/// Settings are checked by [`build`](Self::build), which fails with `invalid_input`
/// instead of correcting them.
///
/// ```
/// use std::time::Duration;
/// use krusta_otlp::OtlpExporter;
///
/// let exporter = OtlpExporter::builder()
///     .endpoint("https://otlp.example.com/v1/traces")
///     .header("authorization", "Bearer secret")
///     .service_name("support-bot")
///     .timeout(Duration::from_secs(5))
///     .build()?;
/// assert!(!format!("{exporter:?}").contains("secret"), "header values are redacted");
///
/// let err = OtlpExporter::builder().endpoint("ftp://nope").build().unwrap_err();
/// assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone)]
#[must_use]
pub struct OtlpExporterBuilder {
    endpoint: String,
    headers: Vec<(String, String)>,
    timeout: Duration,
    connect_timeout: Duration,
    service_name: String,
    resource: Vec<(String, String)>,
}

impl Default for OtlpExporterBuilder {
    fn default() -> Self {
        Self {
            endpoint: DEFAULT_ENDPOINT.to_owned(),
            headers: Vec::new(),
            timeout: DEFAULT_TIMEOUT,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            service_name: DEFAULT_SERVICE_NAME.to_owned(),
            resource: Vec::new(),
        }
    }
}

impl OtlpExporterBuilder {
    /// Reads the standard OpenTelemetry exporter variables (see the table above). For each
    /// setting the traces-specific variable wins over the general one; unset or empty
    /// variables keep the default.
    ///
    /// Fails with `invalid_input` for a malformed value (a timeout that is not a positive
    /// number of milliseconds, a header without `=`; the message names the variable, never
    /// its value, which may hold a key), and with `unsupported` when
    /// `OTEL_EXPORTER_OTLP_(TRACES_)PROTOCOL` is not `http/json` or
    /// `OTEL_EXPORTER_OTLP_(TRACES_)COMPRESSION` is not `none`: this exporter speaks OTLP/HTTP
    /// with JSON bodies, uncompressed. When the general `OTEL_EXPORTER_OTLP_PROTOCOL` is set
    /// for other exporters (often `http/protobuf`), set
    /// `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/json`, which wins.
    ///
    /// Two deliberate differences from the OpenTelemetry specification, which asks SDKs to
    /// warn about and ignore invalid values and reads a timeout of `0` as "no limit": here
    /// an invalid value is an error (never a silent default), and `0` is rejected, since
    /// every export must have a timeout.
    pub fn from_env() -> Result<Self> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// [`from_env`](Self::from_env) over any variable lookup, so tests need not change the
    /// process environment.
    pub(crate) fn from_vars(get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let var = |name: &str| get(name).filter(|v| !v.trim().is_empty());
        // The traces-specific variable, else the general one, with the name that was read.
        let pick = |suffix: &str| {
            let traces = format!("OTEL_EXPORTER_OTLP_TRACES_{suffix}");
            let general = format!("OTEL_EXPORTER_OTLP_{suffix}");
            var(&traces)
                .map(|value| (traces, value))
                .or_else(|| var(&general).map(|value| (general, value)))
        };

        for suffix in ["PROTOCOL", "COMPRESSION"] {
            if let Some((name, value)) = pick(suffix) {
                let expected = if suffix == "PROTOCOL" {
                    PROTOCOL_HTTP_JSON
                } else {
                    "none"
                };
                if value.trim() != expected {
                    return Err(Error::unsupported(format!(
                        "{name}={value}: the Krusta OTLP exporter only supports {expected}"
                    )));
                }
            }
        }

        let mut builder = Self::default();
        if let Some(endpoint) = var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") {
            endpoint.trim().clone_into(&mut builder.endpoint);
        } else if let Some(base) = var("OTEL_EXPORTER_OTLP_ENDPOINT") {
            let base = base.trim();
            builder.endpoint = if base.ends_with('/') {
                format!("{base}{TRACES_PATH}")
            } else {
                format!("{base}/{TRACES_PATH}")
            };
        }
        if let Some((name, value)) = pick("HEADERS") {
            builder.headers = parse_pairs(&name, &value)?;
        }
        if let Some((name, value)) = pick("TIMEOUT") {
            let millis = value
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|ms| *ms > 0)
                .ok_or_else(|| {
                    Error::invalid_input(format!(
                        "{name} must be a positive number of milliseconds"
                    ))
                })?;
            builder.timeout = Duration::from_millis(millis);
        }
        if let Some(value) = var("OTEL_RESOURCE_ATTRIBUTES") {
            builder.resource = parse_pairs("OTEL_RESOURCE_ATTRIBUTES", &value)?;
        }
        // `OTEL_SERVICE_NAME` wins over a `service.name` in `OTEL_RESOURCE_ATTRIBUTES`.
        if let Some(name) = var("OTEL_SERVICE_NAME") {
            name.trim().clone_into(&mut builder.service_name);
        } else if let Some(index) = builder
            .resource
            .iter()
            .position(|(k, _)| k == "service.name")
        {
            builder.service_name = builder.resource.remove(index).1;
        }
        Ok(builder)
    }

    /// Full URL of the traces endpoint, for example `https://collector:4318/v1/traces`. Used
    /// as given: no `/v1/traces` is appended. Must be `http` or `https`.
    pub fn endpoint(mut self, url: impl Into<String>) -> Self {
        self.endpoint = url.into();
        self
    }

    /// Adds a header sent with every export, for example an `authorization` key. Values
    /// never appear in `Debug` output or error messages.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Timeout of one export request, connection included. Must be positive.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Timeout to open a connection to the collector. Must be positive.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// The `service.name` resource attribute: the name backends group traces under.
    pub fn service_name(mut self, name: impl Into<String>) -> Self {
        self.service_name = name.into();
        self
    }

    /// Adds a string resource attribute, for example `deployment.environment.name`.
    /// `service.name` sets [`service_name`](Self::service_name), as in
    /// `OTEL_RESOURCE_ATTRIBUTES`. The `telemetry.sdk.*` keys are set by the exporter, so
    /// [`build`](Self::build) rejects them here.
    pub fn resource_attribute(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        let (key, value) = (key.into(), value.into());
        if key == "service.name" {
            self.service_name = value;
        } else {
            self.resource.push((key, value));
        }
        self
    }

    /// Checks the settings and builds the exporter.
    ///
    /// Fails with `invalid_input` for an endpoint that is not an `http` or `https` URL, a
    /// header name or value HTTP does not allow, a zero timeout, an empty service name or a
    /// `telemetry.sdk.*` resource attribute.
    pub fn build(self) -> Result<OtlpExporter> {
        let endpoint = Url::parse(self.endpoint.trim()).map_err(|err| {
            Error::invalid_input("OTLP endpoint is not a valid URL").with_source(err)
        })?;
        if !matches!(endpoint.scheme(), "http" | "https") {
            return Err(Error::invalid_input(
                "OTLP endpoint must be an http or https URL",
            ));
        }
        if self.timeout.is_zero() || self.connect_timeout.is_zero() {
            return Err(Error::invalid_input("OTLP timeouts must be positive"));
        }
        let service_name = self.service_name.trim();
        if service_name.is_empty() {
            return Err(Error::invalid_input("service name must not be empty"));
        }

        let mut headers = HeaderMap::new();
        for (name, value) in &self.headers {
            let header = HeaderName::from_bytes(name.trim().as_bytes()).map_err(|err| {
                Error::invalid_input(format!("invalid OTLP header name {name:?}")).with_source(err)
            })?;
            // `InvalidHeaderValue` never quotes the value, so a key stays out of the error.
            let mut value = HeaderValue::from_str(value.trim()).map_err(|err| {
                Error::invalid_input(format!("invalid value for OTLP header {name:?}"))
                    .with_source(err)
            })?;
            value.set_sensitive(true);
            headers.append(header, value);
        }

        if let Some((key, _)) = self
            .resource
            .iter()
            .find(|(key, _)| key.starts_with("telemetry.sdk."))
        {
            return Err(Error::invalid_input(format!(
                "resource attribute {key:?} (from resource_attribute or \
                 OTEL_RESOURCE_ATTRIBUTES) is set by the exporter"
            )));
        }
        let mut resource = vec![KeyValue::string("service.name", service_name)];
        resource.extend(
            self.resource
                .iter()
                .map(|(key, value)| KeyValue::string(key, value)),
        );
        resource.extend([
            KeyValue::string("telemetry.sdk.name", "krusta"),
            KeyValue::string("telemetry.sdk.language", "rust"),
            KeyValue::string("telemetry.sdk.version", env!("CARGO_PKG_VERSION")),
        ]);

        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(self.timeout)
            .connect_timeout(self.connect_timeout)
            .redirect(Policy::none())
            .user_agent(concat!("krusta-otlp/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|err| Error::internal("cannot build the HTTP client").with_source(err))?;
        Ok(OtlpExporter::new(http, endpoint, resource))
    }
}

impl fmt::Debug for OtlpExporterBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("OtlpExporterBuilder")
            .field(
                "endpoint",
                &Url::parse(self.endpoint.trim())
                    .map_or_else(|_| "<invalid>".to_owned(), |url| crate::redacted_url(&url)),
            )
            .field("header_names", &header_names)
            .field("timeout", &self.timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("service_name", &self.service_name)
            .field("resource", &self.resource)
            .finish()
    }
}

/// Parses the W3C Baggage-like list the OTLP variables use: `key=value` pairs separated by
/// commas, each part percent-decoded and trimmed. `variable` names the source in errors;
/// values are never quoted, since header lists hold keys.
fn parse_pairs(variable: &str, list: &str) -> Result<Vec<(String, String)>> {
    list.split(',')
        .filter(|item| !item.trim().is_empty())
        .map(|item| {
            let (key, value) = item.split_once('=').ok_or_else(|| {
                Error::invalid_input(format!("{variable} has an entry without '='"))
            })?;
            let key = percent_decode(key.trim(), variable)?;
            if key.is_empty() {
                return Err(Error::invalid_input(format!(
                    "{variable} has an entry with an empty key"
                )));
            }
            Ok((key, percent_decode(value.trim(), variable)?))
        })
        .collect()
}

/// Decodes `%XX` escapes. Fails with `invalid_input` for a broken escape or bytes that are
/// not UTF-8.
fn percent_decode(text: &str, variable: &str) -> Result<String> {
    let invalid = || Error::invalid_input(format!("{variable} has an invalid percent escape"));
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        if byte == b'%' {
            let ([high, low], after) = tail.split_first_chunk::<2>().ok_or_else(invalid)?;
            let digit = |b: u8| char::from(b).to_digit(16).ok_or_else(invalid);
            let value = digit(*high)? * 16 + digit(*low)?;
            bytes.push(u8::try_from(value).map_err(|_| invalid())?);
            rest = after;
        } else {
            bytes.push(byte);
            rest = tail;
        }
    }
    String::from_utf8(bytes).map_err(|_| invalid())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use krusta_core::ErrorCode;

    use super::*;

    fn from(vars: &[(&str, &str)]) -> Result<OtlpExporterBuilder> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        OtlpExporterBuilder::from_vars(|name| vars.get(name).cloned())
    }

    #[test]
    fn no_variables_keep_the_defaults() {
        let builder = from(&[]).unwrap();
        assert_eq!(builder.endpoint, DEFAULT_ENDPOINT);
        assert_eq!(builder.timeout, DEFAULT_TIMEOUT);
        assert_eq!(builder.service_name, DEFAULT_SERVICE_NAME);
        assert!(builder.headers.is_empty());
        builder.build().unwrap();
    }

    #[test]
    fn base_endpoint_gets_the_traces_path() {
        for base in ["https://otel.example.com", "https://otel.example.com/"] {
            let builder = from(&[("OTEL_EXPORTER_OTLP_ENDPOINT", base)]).unwrap();
            assert_eq!(builder.endpoint, "https://otel.example.com/v1/traces");
        }
        let builder = from(&[("OTEL_EXPORTER_OTLP_ENDPOINT", "https://h/otlp")]).unwrap();
        assert_eq!(builder.endpoint, "https://h/otlp/v1/traces");
    }

    #[test]
    fn traces_variables_win_and_are_used_as_given() {
        let builder = from(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://general"),
            (
                "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
                "https://traces/custom",
            ),
            ("OTEL_EXPORTER_OTLP_HEADERS", "a=1"),
            ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "b=2"),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "1000"),
            ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "250"),
        ])
        .unwrap();
        assert_eq!(builder.endpoint, "https://traces/custom");
        assert_eq!(builder.headers, [("b".to_owned(), "2".to_owned())]);
        assert_eq!(builder.timeout, Duration::from_millis(250));
    }

    #[test]
    fn headers_and_resource_attributes_are_percent_decoded() {
        let builder = from(&[
            (
                "OTEL_EXPORTER_OTLP_HEADERS",
                " authorization = Basic%20abc%3D%3D , x-tenant=acme,",
            ),
            (
                "OTEL_RESOURCE_ATTRIBUTES",
                "service.name=from-resource,deployment.environment.name=prod",
            ),
        ])
        .unwrap();
        assert_eq!(
            builder.headers,
            [
                ("authorization".to_owned(), "Basic abc==".to_owned()),
                ("x-tenant".to_owned(), "acme".to_owned()),
            ]
        );
        assert_eq!(builder.service_name, "from-resource");
        assert_eq!(
            builder.resource,
            [("deployment.environment.name".to_owned(), "prod".to_owned())]
        );
        let builder = from(&[
            ("OTEL_SERVICE_NAME", "svc"),
            ("OTEL_RESOURCE_ATTRIBUTES", "service.name=other"),
        ])
        .unwrap();
        assert_eq!(builder.service_name, "svc");
    }

    #[test]
    fn malformed_values_are_rejected_without_quoting_them() {
        for (name, value) in [
            ("OTEL_EXPORTER_OTLP_HEADERS", "secret-without-equals"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "k=secret%zz"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "k=secret%+1"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "k=secret%4"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "=secret"),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "0"),
            ("OTEL_EXPORTER_OTLP_TIMEOUT", "10s"),
        ] {
            let err = from(&[(name, value)]).unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{name}={value}");
            assert!(err.message().contains(name), "{}", err.message());
            assert!(!err.message().contains("secret"), "{}", err.message());
        }
    }

    #[test]
    fn other_protocols_and_compression_are_unsupported() {
        for (name, value) in [
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
            ("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "grpc"),
            ("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip"),
        ] {
            let err = from(&[(name, value)]).unwrap_err();
            assert_eq!(err.code(), ErrorCode::Unsupported, "{name}={value}");
        }
        // The traces-specific protocol wins over a general one set for other exporters.
        from(&[
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
            ("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/json"),
        ])
        .unwrap()
        .build()
        .unwrap();
        from(&[
            ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json"),
            ("OTEL_EXPORTER_OTLP_COMPRESSION", "none"),
        ])
        .unwrap()
        .build()
        .unwrap();
    }

    #[test]
    fn build_rejects_invalid_settings() {
        let invalid = [
            OtlpExporterBuilder::default().endpoint("not a url"),
            OtlpExporterBuilder::default().endpoint("ftp://host/v1/traces"),
            OtlpExporterBuilder::default().timeout(Duration::ZERO),
            OtlpExporterBuilder::default().connect_timeout(Duration::ZERO),
            OtlpExporterBuilder::default().service_name(" "),
            OtlpExporterBuilder::default().header("bad header", "v"),
            OtlpExporterBuilder::default().header("x-key", "line\nbreak"),
            OtlpExporterBuilder::default().resource_attribute("telemetry.sdk.name", "x"),
        ];
        for builder in invalid {
            let shown = format!("{builder:?}");
            let err = builder.build().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{shown}");
        }
    }

    #[test]
    fn service_name_resource_attribute_sets_the_service_name() {
        let builder = OtlpExporterBuilder::default()
            .resource_attribute("service.name", "svc")
            .resource_attribute("team", "ai");
        assert_eq!(builder.service_name, "svc");
        assert_eq!(builder.resource, [("team".to_owned(), "ai".to_owned())]);
    }

    #[test]
    fn debug_redacts_header_values() {
        let builder = OtlpExporterBuilder::default().header("authorization", "Bearer secret");
        let shown = format!("{builder:?}");
        assert!(shown.contains("authorization"));
        assert!(!shown.contains("secret"));
        let builder = OtlpExporterBuilder::default()
            .endpoint("https://user:secret@h/v1/traces?k=secret#secret");
        assert!(!format!("{builder:?}").contains("secret"));
    }
}
