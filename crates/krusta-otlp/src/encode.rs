//! [`SpanRecord`]s to an OTLP/JSON `ExportTraceServiceRequest`.
//!
//! The shapes follow the OTLP protobuf messages in their JSON mapping: `lowerCamelCase`
//! field names, trace and span ids as hex strings (not base64), 64-bit integers
//! (timestamps, `intValue`) as decimal strings, enums as integers.

use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus};
use serde::Serialize;
use serde_json::{Map, Value};

/// Name and version of the instrumentation scope that produced the spans.
const SCOPE_NAME: &str = "krusta";

/// `ExportTraceServiceRequest`.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExportRequest<'a> {
    resource_spans: [ResourceSpans<'a>; 1],
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ResourceSpans<'a> {
    resource: Resource<'a>,
    scope_spans: [ScopeSpans<'a>; 1],
}

#[derive(Debug, Serialize)]
struct Resource<'a> {
    attributes: &'a [KeyValue],
}

#[derive(Debug, Serialize)]
struct ScopeSpans<'a> {
    scope: Scope,
    spans: Vec<Span<'a>>,
}

#[derive(Debug, Serialize)]
struct Scope {
    name: &'static str,
    version: &'static str,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
#[expect(clippy::struct_field_names, reason = "the OTLP field names")]
struct Span<'a> {
    trace_id: &'a str,
    span_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_span_id: Option<&'a str>,
    name: &'a str,
    kind: u8,
    start_time_unix_nano: String,
    end_time_unix_nano: String,
    attributes: Vec<KeyValue>,
    status: Status<'a>,
}

#[derive(Debug, Serialize)]
struct Status<'a> {
    code: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<&'a str>,
}

/// An attribute: a key and its value.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct KeyValue {
    key: String,
    value: AnyValue,
}

impl KeyValue {
    /// A string attribute.
    pub(crate) fn string(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: AnyValue::StringValue(value.into()),
        }
    }

    /// The attribute's key.
    pub(crate) fn key(&self) -> &str {
        &self.key
    }
}

/// `AnyValue`: exactly one of its fields is set, which serde's externally tagged enums
/// write as `{"stringValue": "..."}`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[expect(clippy::enum_variant_names, reason = "the OTLP field names")]
enum AnyValue {
    StringValue(String),
    BoolValue(bool),
    /// A signed 64-bit integer, as a decimal string.
    IntValue(String),
    DoubleValue(f64),
    ArrayValue {
        values: Vec<AnyValue>,
    },
    KvlistValue {
        values: Vec<KeyValue>,
    },
}

/// `SPAN_KIND_INTERNAL`.
const KIND_INTERNAL: u8 = 1;
/// `SPAN_KIND_CLIENT`.
const KIND_CLIENT: u8 = 3;

/// The OTLP span kind. A model call goes to a remote provider, which the GenAI semantic
/// conventions record as `CLIENT`; everything else runs in the process.
fn span_kind(kind: SpanKind) -> u8 {
    match kind {
        SpanKind::Model => KIND_CLIENT,
        // Agent, tool, workflow, step and custom spans, and kinds added later (`SpanKind`
        // is non-exhaustive) until they are mapped here.
        _ => KIND_INTERNAL,
    }
}

fn status(status: &SpanStatus) -> Status<'_> {
    match status {
        SpanStatus::Unset => Status {
            code: 0,
            message: None,
        },
        SpanStatus::Ok => Status {
            code: 1,
            message: None,
        },
        SpanStatus::Error { message } => Status {
            code: 2,
            message: Some(message),
        },
    }
}

/// A JSON value as an `AnyValue`. `null` has no `AnyValue`, so it gives `None` and the
/// attribute (or array item) is left out.
fn any_value(value: &Value) -> Option<AnyValue> {
    Some(match value {
        Value::Null => return None,
        Value::Bool(b) => AnyValue::BoolValue(*b),
        Value::String(s) => AnyValue::StringValue(s.clone()),
        Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(int), _) => AnyValue::IntValue(int.to_string()),
            // Above `i64::MAX` (OTLP integers are signed): a double, like other SDKs.
            (None, Some(double)) => AnyValue::DoubleValue(double),
            (None, None) => AnyValue::StringValue(n.to_string()),
        },
        Value::Array(items) => AnyValue::ArrayValue {
            values: items.iter().filter_map(any_value).collect(),
        },
        Value::Object(map) => AnyValue::KvlistValue {
            values: key_values(map),
        },
    })
}

/// Attributes of a span, leaving out `null`s.
fn key_values(map: &Map<String, Value>) -> Vec<KeyValue> {
    map.iter()
        .filter_map(|(key, value)| {
            any_value(value).map(|value| KeyValue {
                key: key.clone(),
                value,
            })
        })
        .collect()
}

fn span(record: &SpanRecord) -> Span<'_> {
    Span {
        trace_id: record.trace_id.as_str(),
        span_id: record.span_id.as_str(),
        parent_span_id: record.parent_span_id.as_ref().map(SpanId::as_str),
        name: &record.name,
        kind: span_kind(record.kind),
        start_time_unix_nano: record.start_time_unix_nano.to_string(),
        end_time_unix_nano: record.end_time_unix_nano.to_string(),
        attributes: key_values(&record.attributes),
        status: status(&record.status),
    }
}

/// The request that exports `spans`, all under one resource.
pub(crate) fn export_request<'a>(
    resource: &'a [KeyValue],
    spans: &'a [SpanRecord],
) -> ExportRequest<'a> {
    ExportRequest {
        resource_spans: [ResourceSpans {
            resource: Resource {
                attributes: resource,
            },
            scope_spans: [ScopeSpans {
                scope: Scope {
                    name: SCOPE_NAME,
                    version: env!("CARGO_PKG_VERSION"),
                },
                spans: spans.iter().map(span).collect(),
            }],
        }],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::trace::{TraceId, UnixNanos};
    use serde_json::json;

    /// An OTLP attribute list sorted by key: `serde_json::Map` keeps insertion order when
    /// another crate enables its `preserve_order` feature.
    fn sorted(mut attributes: Value) -> Value {
        if let Value::Array(items) = &mut attributes {
            items.sort_by(|a, b| a["key"].as_str().cmp(&b["key"].as_str()));
        }
        attributes
    }

    fn record(kind: SpanKind, status: SpanStatus, attributes: Value) -> SpanRecord {
        SpanRecord {
            trace_id: TraceId::from_u128(0xabc),
            span_id: SpanId::from_u64(2),
            parent_span_id: Some(SpanId::from_u64(1)),
            name: "chat m".into(),
            kind,
            start_time_unix_nano: UnixNanos(1_733_000_000_000_000_001),
            end_time_unix_nano: UnixNanos(1_733_000_000_000_000_002),
            status,
            attributes: match attributes {
                Value::Object(map) => map,
                _ => Map::new(),
            },
        }
    }

    #[test]
    fn encodes_a_span_in_the_otlp_json_mapping() {
        let resource = [KeyValue::string("service.name", "svc")];
        let spans = [record(
            SpanKind::Model,
            SpanStatus::Error {
                message: "model call failed: timeout".into(),
            },
            json!({"gen_ai.usage.input_tokens": 12, "flag": true, "ratio": 0.5}),
        )];
        let body = serde_json::to_value(export_request(&resource, &spans)).unwrap();
        let resource_spans = &body["resourceSpans"][0];
        assert_eq!(
            resource_spans["resource"]["attributes"],
            json!([{"key": "service.name", "value": {"stringValue": "svc"}}])
        );
        assert_eq!(resource_spans["scopeSpans"][0]["scope"]["name"], "krusta");
        let span = &resource_spans["scopeSpans"][0]["spans"][0];
        assert_eq!(span["traceId"], "00000000000000000000000000000abc");
        assert_eq!(span["spanId"], "0000000000000002");
        assert_eq!(span["parentSpanId"], "0000000000000001");
        assert_eq!(span["kind"], KIND_CLIENT);
        assert_eq!(span["startTimeUnixNano"], "1733000000000000001");
        assert_eq!(
            span["status"],
            json!({"code": 2, "message": "model call failed: timeout"})
        );
        assert_eq!(
            sorted(span["attributes"].clone()),
            json!([
                {"key": "flag", "value": {"boolValue": true}},
                {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "12"}},
                {"key": "ratio", "value": {"doubleValue": 0.5}},
            ])
        );
    }

    #[test]
    fn root_span_has_no_parent_and_ok_has_no_message() {
        let mut root = record(SpanKind::Agent, SpanStatus::Ok, json!({}));
        root.parent_span_id = None;
        let body = serde_json::to_value(export_request(&[], &[root])).unwrap();
        let span = &body["resourceSpans"][0]["scopeSpans"][0]["spans"][0];
        assert!(span.get("parentSpanId").is_none());
        assert_eq!(span["kind"], KIND_INTERNAL);
        assert_eq!(span["status"], json!({"code": 1}));
    }

    #[test]
    fn nested_values_nulls_and_large_integers() {
        let values = json!({
            "list": ["a", null, 1],
            "map": {"k": "v", "n": null},
            "gone": null,
            "big": u64::MAX,
        });
        let attributes = key_values(values.as_object().unwrap());
        let body = serde_json::to_value(attributes).unwrap();
        assert_eq!(
            sorted(body),
            json!([
                {"key": "big", "value": {"doubleValue": 1.844_674_407_370_955_2e19}},
                {"key": "list", "value": {"arrayValue": {"values": [
                    {"stringValue": "a"}, {"intValue": "1"}
                ]}}},
                {"key": "map", "value": {"kvlistValue": {"values": [
                    {"key": "k", "value": {"stringValue": "v"}}
                ]}}},
            ])
        );
    }

    #[test]
    fn every_kind_and_status_maps() {
        assert_eq!(span_kind(SpanKind::Tool), KIND_INTERNAL);
        assert_eq!(span_kind(SpanKind::Workflow), KIND_INTERNAL);
        assert_eq!(span_kind(SpanKind::Step), KIND_INTERNAL);
        assert_eq!(span_kind(SpanKind::Custom), KIND_INTERNAL);
        assert_eq!(status(&SpanStatus::Unset).code, 0);
    }
}
