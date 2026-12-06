//! The exporter against a fake OTLP collector (wiremock).

#![expect(clippy::unwrap_used, reason = "tests")]

use std::time::Duration;

use krusta_core::ErrorCode;
use krusta_core::connector::TraceExporter;
use krusta_otlp::OtlpExporter;
use serde_json::{Value, json};
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

async fn collector(status: u16) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/traces"))
        .and(header("content-type", "application/json"))
        .respond_with(ResponseTemplate::new(status).set_body_json(json!({})))
        .mount(&server)
        .await;
    server
}

fn exporter(server: &MockServer) -> OtlpExporter {
    OtlpExporter::builder()
        .endpoint(format!("{}/v1/traces", server.uri()))
        .header("authorization", "Bearer test-key")
        .service_name("support-bot")
        .resource_attribute("deployment.environment.name", "test")
        .build()
        .unwrap()
}

/// The value of attribute `key` in an OTLP attribute list.
fn attribute<'a>(attributes: &'a Value, key: &str) -> &'a Value {
    attributes
        .as_array()
        .unwrap()
        .iter()
        .find(|kv| kv["key"] == key)
        .map_or(&Value::Null, |kv| &kv["value"])
}

#[tokio::test]
async fn passes_the_trace_exporter_suite() {
    let server = collector(200).await;
    krusta_testkit::trace::run_all(|| exporter(&server)).await;
}

#[tokio::test]
async fn sends_one_otlp_json_request_per_batch() {
    let server = collector(200).await;
    let spans = krusta_testkit::trace::run_spans();
    exporter(&server).export(&spans).await.unwrap();

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(
        request.headers.get("authorization").unwrap(),
        "Bearer test-key"
    );
    assert!(
        request
            .headers
            .get("user-agent")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("krusta-otlp/")
    );
    let body: Value = serde_json::from_slice(&request.body).unwrap();
    let resource = &body["resourceSpans"][0]["resource"]["attributes"];
    assert_eq!(
        attribute(resource, "service.name"),
        &json!({"stringValue": "support-bot"})
    );
    assert_eq!(
        attribute(resource, "deployment.environment.name"),
        &json!({"stringValue": "test"})
    );
    assert_eq!(
        attribute(resource, "telemetry.sdk.name"),
        &json!({"stringValue": "krusta"})
    );

    let sent = body["resourceSpans"][0]["scopeSpans"][0]["spans"]
        .as_array()
        .unwrap();
    assert_eq!(sent.len(), spans.len());
    for (sent, span) in sent.iter().zip(&spans) {
        assert_eq!(sent["traceId"], span.trace_id.as_str());
        assert_eq!(sent["spanId"], span.span_id.as_str());
        assert_eq!(sent["name"], span.name);
        assert_eq!(
            sent["startTimeUnixNano"],
            span.start_time_unix_nano.to_string()
        );
    }
    let chat = &sent[0];
    assert_eq!(chat["kind"], 3, "a model call is a CLIENT span");
    assert_eq!(chat["status"], json!({"code": 1}));
    assert_eq!(
        attribute(&chat["attributes"], "gen_ai.usage.input_tokens"),
        &json!({"intValue": "12"})
    );
    let tool = &sent[1];
    assert_eq!(
        tool["status"],
        json!({"code": 2, "message": "tool failed: timeout"})
    );
    assert_eq!(
        attribute(&tool["attributes"], "krusta.test.null"),
        &Value::Null
    );
    let root = sent.last().unwrap();
    assert!(root.get("parentSpanId").is_none());
    assert_eq!(sent[0]["parentSpanId"], root["spanId"]);
}

#[tokio::test]
async fn empty_batch_sends_nothing() {
    let server = collector(200).await;
    exporter(&server).export(&[]).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 0);
}

#[tokio::test]
async fn http_errors_map_to_error_codes() {
    for (status, code) in [
        (401, ErrorCode::Unauthorized),
        (403, ErrorCode::Unauthorized),
        (429, ErrorCode::RateLimited),
        (400, ErrorCode::Backend),
        (503, ErrorCode::Backend),
    ] {
        let server = collector(status).await;
        let err = exporter(&server)
            .export(&krusta_testkit::trace::run_spans())
            .await
            .unwrap_err();
        assert_eq!(err.code(), code, "{status}");
        assert!(!err.message().contains("test-key"));
    }
}

#[tokio::test]
async fn slow_collector_times_out() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .mount(&server)
        .await;
    let exporter = OtlpExporter::builder()
        .endpoint(format!("{}/v1/traces", server.uri()))
        .timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let err = exporter
        .export(&krusta_testkit::trace::run_spans())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout);
}

#[tokio::test]
async fn unreachable_collector_is_a_backend_error() {
    // Bind and drop a listener so the port is very likely closed.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let exporter = OtlpExporter::builder()
        .endpoint(format!("http://127.0.0.1:{port}/v1/traces"))
        .build()
        .unwrap();
    let err = exporter
        .export(&krusta_testkit::trace::run_spans())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
}
