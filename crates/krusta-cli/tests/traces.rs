//! `krusta traces` end to end: the real binary against a real `krusta_server::Server`
//! keeping traces in memory (RFC 0013, "Client and CLI").
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::process::{Command, Output};
use std::sync::Arc;

use krusta_core::connector::{StoreExporter, TraceExporter};
use krusta_core::memory::MemoryTraceStore;
use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos};
use krusta_server::{Server, axum};
use serde_json::Value;

const KRUSTA: &str = env!("CARGO_BIN_EXE_krusta");

/// A span of trace `trace`; span 1 is the root.
fn span(trace: u128, id: u64, kind: SpanKind, start: u64) -> SpanRecord {
    SpanRecord {
        trace_id: TraceId::from_u128(trace),
        span_id: SpanId::from_u64(id),
        parent_span_id: (id > 1).then(|| SpanId::from_u64(1)),
        name: format!("{}-{id}", kind.as_str()),
        kind,
        start_time_unix_nano: UnixNanos(start),
        end_time_unix_nano: UnixNanos(start + 1_500_000),
        status: SpanStatus::Ok,
        attributes: serde_json::Map::new(),
    }
}

/// Serves two traces (the second's root failed; only the first has a model span) without
/// authentication, on a runtime that lives as long as the test; returns the base URL.
fn serve() -> (tokio::runtime::Runtime, String) {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let url = runtime.block_on(async {
        let store = Arc::new(MemoryTraceStore::default());
        let mut failed = span(2, 1, SpanKind::Agent, 20);
        failed.status = SpanStatus::Error {
            message: "boom".into(),
        };
        StoreExporter::new(Arc::clone(&store))
            .export(&[
                span(1, 1, SpanKind::Agent, 10),
                span(1, 2, SpanKind::Model, 12),
                failed,
            ])
            .await
            .unwrap();
        let server = Server::builder().trace_store(store).build().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
        format!("http://{addr}")
    });
    (runtime, url)
}

fn krusta(server: &str, args: &[&str]) -> Output {
    Command::new(KRUSTA)
        .args(args)
        .args(["--server", server])
        .env_remove("KRUSTA_API_KEY")
        .output()
        .unwrap()
}

/// Stdout of a successful run, parsed as JSON.
fn json(output: &Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn trace_ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["trace_id"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn traces_are_listed_read_queried_and_aggregated() {
    let (_runtime, server) = serve();
    let (one, two) = (
        TraceId::from_u128(1).to_string(),
        TraceId::from_u128(2).to_string(),
    );

    // Not a terminal: JSON by default.
    let all = json(&krusta(&server, &["traces", "list"]));
    assert_eq!(trace_ids(&all), [two.clone(), one.clone()]);
    let failed = json(&krusta(&server, &["traces", "list", "--status", "error"]));
    assert_eq!(trace_ids(&failed), std::slice::from_ref(&two));
    let first = json(&krusta(&server, &["traces", "list", "--limit", "1"]));
    assert_eq!(trace_ids(&first), [two]);
    assert!(first["next_cursor"].is_string());

    let detail = json(&krusta(&server, &["traces", "get", &one]));
    assert_eq!(detail["spans"].as_array().unwrap().len(), 2);

    let filter = r#"{"has_span":{"kinds":["model"]}}"#;
    let queried = json(&krusta(&server, &["traces", "query", "--filter", filter]));
    assert_eq!(trace_ids(&queried), std::slice::from_ref(&one));

    let query = r#"{"time":{"start_unix_nano":"0","end_unix_nano":"100"},"measures":[{"type":"count"}],"group_by":[{"type":"kind"}]}"#;
    let output = krusta(
        &server,
        &["traces", "aggregate", "--query", query, "--format", "table"],
    );
    assert!(output.status.success());
    let table = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = table.lines().collect();
    assert_eq!(
        lines[0].split_whitespace().collect::<Vec<_>>(),
        ["KIND", "COUNT"]
    );
    let mut rows: Vec<Vec<&str>> = lines[1..]
        .iter()
        .map(|line| line.split_whitespace().collect())
        .collect();
    rows.sort();
    assert_eq!(rows, [vec!["agent", "2"], vec!["model", "1"]]);

    let output = krusta(&server, &["traces", "get", &one, "--format", "table"]);
    let table = String::from_utf8(output.stdout).unwrap();
    assert!(table.starts_with("SPAN"), "{table}");
    assert!(table.contains("  model-2"), "{table}");
    assert!(table.contains("1.5ms"), "{table}");
}

#[test]
fn errors_exit_with_a_message() {
    let (_runtime, server) = serve();
    let missing = TraceId::from_u128(9).to_string();
    let output = krusta(&server, &["traces", "get", &missing]);
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains("not found"));

    // A bad argument is a usage error (exit 2), before any request.
    let output = krusta(&server, &["traces", "list", "--status", "maybe"]);
    assert_eq!(output.status.code(), Some(2));
}
