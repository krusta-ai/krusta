//! The trace query routes (RFC 0013, "HTTP routes"): `POST /v1/traces/query`,
//! `POST /v1/spans/query` and `POST /v1/traces/aggregate`, who may use them, and tenant
//! isolation.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use krusta_core::connector::{StoreExporter, TraceExporter};
use krusta_core::id::{ProjectId, UserId};
use krusta_core::memory::MemoryTraceStore;
use krusta_core::principal::{Caller, Principal, ProjectRole};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
use krusta_core::{Error, Result};
use krusta_server::{Authenticator, Server, TenancyMode};
use serde_json::{Value, json};
use tower::ServiceExt;

/// Reads the caller from its token, `<tenant>:<role>` (`owner`, `member`, or
/// `project-owner`: an owner of one project only).
struct RoleAuth;

#[async_trait::async_trait]
impl Authenticator for RoleAuth {
    async fn authenticate(&self, headers: &HeaderMap) -> Result<RequestContext> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| Error::unauthorized("no token"))?;
        let (tenant, role) = token
            .split_once(':')
            .ok_or_else(|| Error::unauthorized("unknown token"))?;
        let mut scope = Scope::tenant(tenant.try_into()?);
        let roles = match role {
            "owner" => vec![ProjectRole::Owner],
            "member" => vec![ProjectRole::Member],
            "project-owner" => {
                scope.project_id = Some(ProjectId::try_from("support")?);
                vec![ProjectRole::Owner]
            }
            _ => return Err(Error::unauthorized("unknown role")),
        };
        let ana = Principal::User {
            user_id: UserId::from_static("ana"),
        };
        Ok(RequestContext::new(
            Caller::new(Some(ana), scope).with_roles(roles),
        ))
    }
}

/// A span of trace `trace` in `tenant`, started at `start` ns.
fn span(tenant: &str, trace: u128, id: u64, kind: SpanKind, start: u64) -> SpanRecord {
    let mut attributes = serde_json::Map::new();
    attributes.insert(attr::KRUSTA_TENANT_ID.into(), tenant.into());
    SpanRecord {
        trace_id: TraceId::from_u128(trace),
        span_id: SpanId::from_u64(id),
        parent_span_id: (id > 1).then(|| SpanId::from_u64(1)),
        name: format!("{}-{id}", kind.as_str()),
        kind,
        start_time_unix_nano: UnixNanos(start),
        end_time_unix_nano: UnixNanos(start + 10),
        status: SpanStatus::Ok,
        attributes,
    }
}

/// A store with two traces in `tenant` (the second has a failed tool span) and one in
/// `globex`.
async fn store(tenant: &str) -> Arc<MemoryTraceStore> {
    let store = Arc::new(MemoryTraceStore::default());
    let mut failed = span(tenant, 2, 2, SpanKind::Tool, 25);
    failed.status = SpanStatus::Error {
        message: "boom".into(),
    };
    StoreExporter::new(Arc::clone(&store))
        .export(&[
            span(tenant, 1, 1, SpanKind::Agent, 10),
            span(tenant, 1, 2, SpanKind::Model, 12),
            span(tenant, 2, 1, SpanKind::Agent, 20),
            failed,
            span("globex", 3, 1, SpanKind::Agent, 30),
        ])
        .await
        .unwrap();
    store
}

fn router(auth: bool, store: Option<Arc<MemoryTraceStore>>) -> Router {
    let mut builder = Server::builder();
    if auth {
        builder = builder.auth(Arc::new(RoleAuth)).tenancy(TenancyMode::Multi);
    }
    if let Some(store) = store {
        builder = builder.trace_store(store);
    }
    builder.build().unwrap().router()
}

async fn post(router: &Router, token: Option<&str>, uri: &str, body: Value) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

fn trace_ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["trace_id"].as_str().unwrap().to_owned())
        .collect()
}

fn hex(trace: u128) -> String {
    TraceId::from_u128(trace).as_str().to_owned()
}

/// `POST /v1/traces/query` takes a full `TraceFilter` and pages. Without authentication
/// every trace that names no run is visible (RFC 0006).
#[tokio::test]
async fn trace_queries_filter_and_page() {
    let router = router(false, Some(store("default").await));
    let (status, page) = post(&router, None, "/v1/traces/query", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(trace_ids(&page), [hex(2), hex(1)]);

    let failed_tool = json!({"filter": {"has_span": {"kinds": ["tool"], "status": "error"}}});
    let (_, page) = post(&router, None, "/v1/traces/query", failed_tool).await;
    assert_eq!(trace_ids(&page), [hex(2)]);

    let (_, first) = post(&router, None, "/v1/traces/query", json!({"limit": 1})).await;
    assert_eq!(trace_ids(&first), [hex(2)]);
    let cursor = first["next_cursor"].clone();
    let (_, rest) = post(&router, None, "/v1/traces/query", json!({"cursor": cursor})).await;
    assert_eq!(trace_ids(&rest), [hex(1)]);
    assert_eq!(rest["next_cursor"], Value::Null);
}

/// Bodies that do not read answer `400 invalid_input` before the store is called.
#[tokio::test]
async fn invalid_queries_are_invalid_input() {
    let router = router(false, Some(store("default").await));
    for (uri, body) in [
        ("/v1/traces/query", json!({"limit": 0})),
        ("/v1/traces/query", json!({"limit": 1001})),
        ("/v1/traces/query", json!({"cursor": "nonsense"})),
        (
            "/v1/traces/query",
            json!({"filter": {"root": {"kinds": ["teleport"]}}}),
        ),
        (
            "/v1/spans/query",
            json!({"cursor": "t:1:00000000000000000000000000000001"}),
        ),
        ("/v1/spans/query", json!({"filter": {"status": "lost"}})),
        (
            "/v1/traces/aggregate",
            json!({"measures": [{"type": "count"}]}),
        ),
        (
            "/v1/traces/aggregate",
            json!({"time": {"start_unix_nano": "0", "end_unix_nano": "100"}, "measures": []}),
        ),
    ] {
        let (status, answer) = post(&router, None, uri, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {body}: {answer}");
        assert_eq!(answer["error"]["code"], "invalid_input", "{uri} {body}");
    }
}

/// A misspelled condition answers `400 invalid_input` naming the field, instead of being
/// dropped and matching every trace (#791).
#[tokio::test]
async fn unknown_filter_fields_are_invalid_input() {
    let router = router(false, Some(store("default").await));
    let time = json!({"start_unix_nano": "0", "end_unix_nano": "100"});
    for (uri, body, field) in [
        (
            "/v1/traces/query",
            json!({"filter": {"root": {"agant_id": "support"}}, "limit": 20}),
            "agant_id",
        ),
        (
            "/v1/traces/query",
            json!({"filter": {"has_span": {"status": "error", "kindz": ["tool"]}}}),
            "kindz",
        ),
        ("/v1/traces/query", json!({"filter": {}, "page": 2}), "page"),
        (
            "/v1/spans/query",
            json!({"filter": {"time": {"start_unix_nanos": "5"}}}),
            "start_unix_nanos",
        ),
        (
            "/v1/spans/query",
            json!({"filter": {"attributes": [{"key": "a", "op": {"type": "exists", "value": 1}}]}}),
            "value",
        ),
        (
            "/v1/traces/aggregate",
            json!({"time": time, "measures": [{"type": "count"}], "filter": {"agant_id": "x"}}),
            "agant_id",
        ),
        (
            "/v1/traces/aggregate",
            json!({"time": time, "measures": [{"type": "count"}], "groupby": [{"type": "agent"}]}),
            "groupby",
        ),
    ] {
        let (status, answer) = post(&router, None, uri, body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} {body}: {answer}");
        assert_eq!(answer["error"]["code"], "invalid_input", "{uri} {body}");
        let message = answer["error"]["message"].as_str().unwrap_or_default();
        assert!(
            message.contains(&format!("`{field}`")),
            "{uri} {body}: {message}"
        );
    }
}

/// Span queries and aggregations read the caller's tenant only.
#[tokio::test]
async fn span_queries_and_aggregations_read_the_callers_tenant() {
    let router = router(true, Some(store("acme").await));
    let owner = Some("acme:owner");
    let (status, page) = post(&router, owner, "/v1/spans/query", json!({})).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let spans = page["items"].as_array().unwrap();
    assert_eq!(spans.len(), 4);
    assert!(
        spans
            .iter()
            .all(|s| s["attributes"][attr::KRUSTA_TENANT_ID] == "acme")
    );

    let by_kind = json!({
        "time": {"start_unix_nano": "0", "end_unix_nano": "1000"},
        "measures": [{"type": "count"}, {"type": "error_count"}],
        "group_by": [{"type": "kind"}],
    });
    let (status, result) = post(&router, owner, "/v1/traces/aggregate", by_kind).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    let rows: Vec<(String, f64, f64)> = result["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["group"][0].as_str().unwrap().to_owned(),
                r["values"][0].as_f64().unwrap(),
                r["values"][1].as_f64().unwrap(),
            )
        })
        .collect();
    let mut rows = rows;
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        rows,
        [
            ("agent".to_owned(), 2.0, 0.0),
            ("model".to_owned(), 1.0, 0.0),
            ("tool".to_owned(), 1.0, 1.0),
        ]
    );
}

/// With authentication on, trace and span queries and aggregations need the `owner` role
/// at the tenant level; anyone else is `403 policy_denied`, before the body is read.
#[tokio::test]
async fn trace_queries_and_aggregations_need_a_tenant_owner() {
    let router = router(true, Some(store("acme").await));
    for token in ["acme:member", "acme:project-owner"] {
        for uri in [
            "/v1/traces/query",
            "/v1/spans/query",
            "/v1/traces/aggregate",
        ] {
            // The body is not even valid: the role check comes first.
            let (status, answer) = post(&router, Some(token), uri, json!("not a query")).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{token} {uri}");
            assert_eq!(answer["error"]["code"], "policy_denied", "{token} {uri}");
        }
    }
    // A tenant owner may query traces, and still sees only those whose runs they own
    // (RFC 0006, "Traces"): here none.
    let (status, page) = post(&router, Some("acme:owner"), "/v1/traces/query", json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(trace_ids(&page), Vec::<String>::new());
    let (status, _) = post(&router, None, "/v1/spans/query", json!({})).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// Without a trace store the routes answer `501 unsupported`.
#[tokio::test]
async fn trace_queries_are_unsupported_without_a_store() {
    let router = router(false, None);
    for uri in ["/v1/traces/query", "/v1/spans/query"] {
        let (status, _) = post(&router, None, uri, json!({})).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{uri}");
    }
    let count = json!({"time": {"start_unix_nano": "0", "end_unix_nano": "1"}, "measures": [{"type": "count"}]});
    let (status, _) = post(&router, None, "/v1/traces/aggregate", count).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
}
