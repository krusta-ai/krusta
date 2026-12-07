//! The trace calls of the client against a real `krusta_server::Server` (RFC 0013,
//! "Client and CLI").
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use krusta_client::Client;
use krusta_core::ErrorCode;
use krusta_core::connector::{StoreExporter, TraceExporter};
use krusta_core::memory::MemoryTraceStore;
use krusta_core::observe::{
    AggregateQuery, SpanFilter, SpanQueryRequest, StatusFilter, TimeRange, TraceFilter,
    TraceQueryRequest,
};
use krusta_core::page::PageRequest;
use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos};
use krusta_server::{Server, SimpleAuth, axum};
use serde_json::json;

/// A span of trace `trace`; span 1 is the root.
fn span(trace: u128, id: u64, kind: SpanKind, start: u64) -> SpanRecord {
    SpanRecord {
        trace_id: TraceId::from_u128(trace),
        span_id: SpanId::from_u64(id),
        parent_span_id: (id > 1).then(|| SpanId::from_u64(1)),
        name: format!("{}-{id}", kind.as_str()),
        kind,
        start_time_unix_nano: UnixNanos(start),
        end_time_unix_nano: UnixNanos(start + 10),
        status: SpanStatus::Ok,
        attributes: serde_json::Map::new(),
    }
}

/// A server keeping two traces in memory (the second's root failed, and only the first
/// has a model span), with or without authentication, and its client. `SimpleAuth`
/// callers have no role.
async fn start(auth: bool) -> Client {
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
    let mut builder = Server::builder().trace_store(store);
    if auth {
        builder = builder.auth(Arc::new(SimpleAuth::new().token("t", "ana").unwrap()));
    }
    let server = builder.build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
    let client = Client::new(&format!("http://{addr}")).unwrap();
    if auth {
        client.with_token("t").unwrap()
    } else {
        client
    }
}

fn ids<'a>(traces: impl IntoIterator<Item = &'a TraceId>) -> Vec<String> {
    traces.into_iter().map(ToString::to_string).collect()
}

#[tokio::test]
async fn traces_are_listed_queried_and_aggregated() {
    let client = start(false).await;
    let (one, two) = (TraceId::from_u128(1), TraceId::from_u128(2));

    let all = client
        .list_traces(&SpanFilter::default(), &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(
        ids(all.items.iter().map(|t| &t.trace_id)),
        ids([&two, &one])
    );
    let failed = SpanFilter {
        status: Some(StatusFilter::Error),
        ..SpanFilter::default()
    };
    let listed = client
        .list_traces(&failed, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(ids(listed.items.iter().map(|t| &t.trace_id)), ids([&two]));
    let early = SpanFilter {
        time: TimeRange::new(None, Some(UnixNanos(15))).unwrap(),
        ..SpanFilter::default()
    };
    let listed = client
        .list_traces(&early, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(ids(listed.items.iter().map(|t| &t.trace_id)), ids([&one]));

    let with_model = TraceQueryRequest {
        filter: TraceFilter {
            has_span: Some(SpanFilter {
                kinds: vec![SpanKind::Model],
                ..SpanFilter::default()
            }),
            ..TraceFilter::default()
        },
        ..TraceQueryRequest::default()
    };
    let queried = client.query_traces(&with_model).await.unwrap();
    assert_eq!(ids(queried.items.iter().map(|t| &t.trace_id)), ids([&one]));

    let spans = client
        .query_spans(&SpanQueryRequest {
            filter: SpanFilter {
                trace_id: Some(one.clone()),
                ..SpanFilter::default()
            },
            ..SpanQueryRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(spans.items.len(), 2);

    let query: AggregateQuery = serde_json::from_value(json!({
        "time": {"start_unix_nano": "0", "end_unix_nano": "100"},
        "measures": [{"type": "count"}],
        "group_by": [{"type": "kind"}],
    }))
    .unwrap();
    let result = client.aggregate_traces(&query).await.unwrap();
    let mut counts: Vec<(String, f64)> = result
        .rows
        .iter()
        .map(|row| {
            let group = serde_json::to_value(&row.group[0]).unwrap();
            (group.as_str().unwrap().to_owned(), row.values[0].unwrap())
        })
        .collect();
    counts.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        counts,
        [("agent".to_owned(), 2.0), ("model".to_owned(), 1.0)]
    );

    // A root condition the listing route does not take is refused before sending.
    let model = SpanFilter {
        kinds: vec![SpanKind::Model],
        ..SpanFilter::default()
    };
    let err = client
        .list_traces(&model, &PageRequest::first(10))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}

#[tokio::test]
async fn queries_need_a_tenant_owner() {
    // `SimpleAuth` callers have no role: listings filter by ownership (none of these
    // traces names a run of theirs), queries and aggregations are refused.
    let client = start(true).await;
    let listed = client
        .list_traces(&SpanFilter::default(), &PageRequest::first(10))
        .await
        .unwrap();
    assert!(listed.items.is_empty());
    let err = client
        .query_traces(&TraceQueryRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::PolicyDenied);
    let err = client
        .query_spans(&SpanQueryRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::PolicyDenied);
    let query: AggregateQuery = serde_json::from_value(json!({
        "time": {"start_unix_nano": "0", "end_unix_nano": "100"},
        "measures": [{"type": "count"}],
    }))
    .unwrap();
    let err = client.aggregate_traces(&query).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::PolicyDenied);
    assert!(
        client
            .get_trace(&TraceId::from_u128(1))
            .await
            .unwrap()
            .is_none()
    );
}
