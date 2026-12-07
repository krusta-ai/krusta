//! The dataset routes (RFC 0017): CRUD, items, versions and history through the router,
//! who may use them, and tenant isolation.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use krusta_core::connector::DatasetStore;
use krusta_core::dataset::{
    Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemFilter, ItemRevision, ItemWrite,
    NewDataset, NewItem, PurgedSources, VersionInfo,
};
use krusta_core::id::{DatasetId, DatasetItemId, DatasetName, ProjectId, TenantId, UserId};
use krusta_core::memory::MemoryDatasetStore;
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::{Caller, Principal, ProjectRole};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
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

fn server() -> Router {
    Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .datasets(Arc::new(MemoryDatasetStore::default()))
        .build()
        .unwrap()
        .router()
}

fn request(token: Option<&str>, method: Method, uri: &str, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

/// Sends a request and returns the status and the JSON body (`Null` when empty).
async fn call(
    router: &Router,
    token: Option<&str>,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(request(token, method, uri, body))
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

const OWNER: Option<&str> = Some("acme:owner");

/// Creates a dataset named `name` as the acme owner and returns its id.
async fn create(router: &Router, name: &str) -> String {
    let (status, body) = call(
        router,
        OWNER,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": name, "description": "Golden answers."})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn datasets_are_created_read_updated_and_deleted() {
    let router = server();
    let id = create(&router, "golden").await;

    let (status, body) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("/v1/datasets/{id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "golden");
    assert_eq!(body["tenant_id"], "acme");
    assert_eq!(body["item_count"], 0);

    let (status, body) = call(&router, OWNER, Method::GET, "/v1/datasets?limit=10", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["items"].as_array().unwrap().len(), 1);

    let (status, body) = call(
        &router,
        OWNER,
        Method::PATCH,
        &format!("/v1/datasets/{id}"),
        Some(json!({"name": "golden-v2", "description": null})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["name"], "golden-v2");
    assert!(body.get("description").is_none());

    let (status, body) = call(
        &router,
        OWNER,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": "golden-v2"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "conflict");

    let uri = format!("/v1/datasets/{id}");
    let (status, _) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, body) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");
    // Deleting is idempotent.
    let (status, _) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

/// A dataset with two versions: version 1 writes two items, version 2 changes the refund
/// question. Returns the items URI and the refund item's id.
async fn faq_with_two_versions(router: &Router) -> (String, String) {
    let id = create(router, "faq").await;
    let items = format!("/v1/datasets/{id}/items");
    let (status, body) = call(
        router,
        OWNER,
        Method::POST,
        &items,
        Some(json!({
            "expected_version": 0,
            "upsert": [
                {"input": "What is the refund window?", "ground_truth": "30 days"},
                {"input": "Do you ship abroad?"}
            ]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"version": 1}));

    let (status, body) = call(
        router,
        OWNER,
        Method::GET,
        &format!("{items}?q=REFUND"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let found = body["items"].as_array().unwrap();
    assert_eq!(found.len(), 1);
    let item_id = found[0]["id"].as_str().unwrap().to_owned();

    let (status, body) = call(
        router,
        OWNER,
        Method::POST,
        &items,
        Some(json!({
            "expected_version": 1,
            "upsert": [{"id": item_id, "input": "What is the refund window now?"}]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"version": 2}));
    (items, item_id)
}

#[tokio::test]
async fn items_are_read_at_any_version() {
    let router = server();
    let (items, item_id) = faq_with_two_versions(&router).await;
    let item = format!("{items}/{item_id}");
    let (status, body) = call(&router, OWNER, Method::GET, &item, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["input"], "What is the refund window now?");
    let (_, body) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("{item}?version=1"),
        None,
    )
    .await;
    assert_eq!(body["input"], "What is the refund window?");
    let uri = format!("{items}?version=1&source=manual");
    let (status, body) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["items"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn history_and_versions_list_every_write() {
    let router = server();
    let (items, item_id) = faq_with_two_versions(&router).await;
    let uri = format!("{items}/{item_id}/history");
    let (status, body) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK);
    let versions: Vec<&Value> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|revision| &revision["version"])
        .collect();
    assert_eq!(versions, [&json!(1), &json!(2)]);

    let uri = items.replace("/items", "/versions");
    let (status, body) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK);
    let listed: Vec<(&Value, &Value)> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|info| (&info["version"], &info["changed"]))
        .collect();
    assert_eq!(listed, [(&json!(2), &json!(1)), (&json!(1), &json!(2))]);
}

#[tokio::test]
async fn stale_writes_conflict_and_deletes_go_through_the_batch() {
    let router = server();
    let (items, item_id) = faq_with_two_versions(&router).await;
    // A stale `expected_version` is a conflict and writes nothing.
    let (status, body) = call(
        &router,
        OWNER,
        Method::POST,
        &items,
        Some(json!({"expected_version": 1, "delete": [item_id]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"]["code"], "conflict");
    let item = format!("{items}/{item_id}");
    let (status, _) = call(&router, OWNER, Method::GET, &item, None).await;
    assert_eq!(status, StatusCode::OK);

    let delete = json!({"delete": [item_id]});
    let (status, body) = call(&router, OWNER, Method::POST, &items, Some(delete)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"version": 3}));
    let (status, body) = call(&router, OWNER, Method::GET, &item, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");
}

#[tokio::test]
async fn invalid_requests_are_invalid_input() {
    let router = server();
    let id = create(&router, "faq").await;
    let items = format!("/v1/datasets/{id}/items");
    for uri in [
        format!("{items}?version=0"),
        format!("{items}?version=1"),
        format!("{items}?source=webhook"),
        format!("{items}?q="),
        format!("{items}?limit=0"),
        format!("{items}?cursor=not%20an%20id"),
        "/v1/datasets/not%20an%20id".to_owned(),
    ] {
        let (status, body) = call(&router, OWNER, Method::GET, &uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["error"]["code"], "invalid_input", "{uri}");
    }
    for write in [json!({}), json!({"upsert": [{"id": "dsi_x"}]}), json!([1])] {
        let (status, body) = call(&router, OWNER, Method::POST, &items, Some(write.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{write}: {body}");
        assert_eq!(body["error"]["code"], "invalid_input", "{write}");
    }
    let (status, body) = call(
        &router,
        OWNER,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": "typed", "input_schema": {"type": "object"}})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["error"]["code"], "unsupported");
}

#[tokio::test]
async fn only_tenant_owners_may_use_datasets() {
    let router = server();
    let id = create(&router, "faq").await;
    let requests = [
        (Method::GET, "/v1/datasets".to_owned(), None),
        (
            Method::POST,
            "/v1/datasets".to_owned(),
            Some(json!({"name": "mine"})),
        ),
        (Method::GET, format!("/v1/datasets/{id}"), None),
        (
            Method::PATCH,
            format!("/v1/datasets/{id}"),
            Some(json!({"name": "x"})),
        ),
        (Method::DELETE, format!("/v1/datasets/{id}"), None),
        (Method::GET, format!("/v1/datasets/{id}/versions"), None),
        (Method::GET, format!("/v1/datasets/{id}/items"), None),
        (
            Method::POST,
            format!("/v1/datasets/{id}/items"),
            Some(json!({"upsert": [{"input": "hi"}]})),
        ),
        (Method::GET, format!("/v1/datasets/{id}/items/dsi_1"), None),
        (
            Method::GET,
            format!("/v1/datasets/{id}/items/dsi_1/history"),
            None,
        ),
        (Method::GET, format!("/v1/datasets/{id}/snapshot"), None),
        (
            Method::POST,
            format!("/v1/datasets/{id}/snapshot"),
            Some(json!({})),
        ),
    ];
    for token in ["acme:member", "acme:project-owner"] {
        for (method, uri, body) in &requests {
            let (status, answer) =
                call(&router, Some(token), method.clone(), uri, body.clone()).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{token} {method} {uri}");
            assert_eq!(
                answer["error"]["code"], "policy_denied",
                "{token} {method} {uri}"
            );
        }
    }
    // Refused before the body or query is read: a malformed one is still 403.
    let uri = format!("/v1/datasets/{id}/items?source=webhook");
    let (status, _) = call(&router, Some("acme:member"), Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let uri = format!("/v1/datasets/{id}/items");
    let (status, _) = call(
        &router,
        Some("acme:member"),
        Method::POST,
        &uri,
        Some(json!([1])),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // Nothing changed.
    let (status, body) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("/v1/datasets/{id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "faq");
    assert_eq!(body["item_count"], 0);
    let (status, _) = call(&router, None, Method::GET, "/v1/datasets", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn tenants_do_not_see_each_others_datasets() {
    let router = server();
    let id = create(&router, "faq").await;
    let other = Some("globex:owner");
    let (status, _) = call(
        &router,
        other,
        Method::GET,
        &format!("/v1/datasets/{id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (_, body) = call(&router, other, Method::GET, "/v1/datasets", None).await;
    assert_eq!(body["items"], json!([]));
    let (status, _) = call(
        &router,
        other,
        Method::POST,
        &format!("/v1/datasets/{id}/items"),
        Some(json!({"upsert": [{"input": "hi"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let uri = format!("/v1/datasets/{id}");
    let (status, _) = call(
        &router,
        other,
        Method::PATCH,
        &uri,
        Some(json!({"name": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // A delete is idempotent, so it answers 204, and deletes nothing.
    let (status, _) = call(&router, other, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, body) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["name"], "faq");
    // The same name is free in another tenant.
    let (status, _) = call(
        &router,
        other,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": "faq"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
}

#[tokio::test]
async fn without_auth_anyone_may_use_datasets() {
    let router = Server::builder()
        .datasets(Arc::new(MemoryDatasetStore::default()))
        .build()
        .unwrap()
        .router();
    let (status, body) = call(
        &router,
        None,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": "faq"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["tenant_id"], "default");
}

#[tokio::test]
async fn a_server_without_a_dataset_store_answers_unsupported() {
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .build()
        .unwrap()
        .router();
    let (status, body) = call(&router, OWNER, Method::GET, "/v1/datasets", None).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
    assert_eq!(body["error"]["code"], "unsupported");
    // The role is checked first.
    let (status, _) = call(
        &router,
        Some("acme:member"),
        Method::GET,
        "/v1/datasets",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_write_may_be_larger_than_the_default_body_limit() {
    let router = server();
    let id = create(&router, "large").await;
    let text = "a".repeat(900 * 1024);
    let upsert: Vec<Value> = (0..4).map(|_| json!({"input": text})).collect();
    let uri = format!("/v1/datasets/{id}/items");
    let (status, body) = call(
        &router,
        OWNER,
        Method::POST,
        &uri,
        Some(json!({"upsert": upsert})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"version": 1}));
    // Other routes keep the default limit.
    let metadata = json!({"text": "a".repeat(3 * 1024 * 1024)});
    let uri = format!("/v1/datasets/{id}");
    let (status, body) = call(
        &router,
        OWNER,
        Method::PATCH,
        &uri,
        Some(json!({"metadata": metadata})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"]["code"], "invalid_input");
}

#[tokio::test]
async fn a_write_must_be_declared_as_json() {
    let router = server();
    let id = create(&router, "faq").await;
    let uri = format!("/v1/datasets/{id}/items");
    let body = json!({"upsert": [{"input": "hi"}]}).to_string();
    for content_type in [
        None,
        Some("text/plain"),
        Some("application/x-www-form-urlencoded"),
    ] {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri(&uri)
            .header(header::AUTHORIZATION, "Bearer acme:owner");
        if let Some(content_type) = content_type {
            builder = builder.header(header::CONTENT_TYPE, content_type);
        }
        let response = router
            .clone()
            .oneshot(builder.body(Body::from(body.clone())).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "{content_type:?}"
        );
    }
    // Nothing was written; a JSON type with parameters is accepted.
    let (_, dataset) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("/v1/datasets/{id}"),
        None,
    )
    .await;
    assert!(dataset.get("latest_version").is_none());
    let request = Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .header(header::AUTHORIZATION, "Bearer acme:owner")
        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
        .body(Body::from(body))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

/// Sends a raw body with `content_type` as the acme owner; returns the status and body.
async fn send_raw(
    router: &Router,
    method: Method,
    uri: &str,
    content_type: &str,
    body: Vec<u8>,
) -> (StatusCode, Vec<u8>, Option<String>) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, "Bearer acme:owner")
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(body))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let kind = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|v| v.to_str().unwrap().to_owned());
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, bytes.to_vec(), kind)
}

/// `lines` as a JSON Lines file.
fn to_file(lines: &[Value]) -> String {
    use std::fmt::Write as _;
    lines.iter().fold(String::new(), |mut file, line| {
        writeln!(file, "{line}").unwrap();
        file
    })
}

/// Exports `uri` as the acme owner and returns the snapshot's lines as JSON.
async fn export(router: &Router, uri: &str) -> Vec<Value> {
    let (status, body, kind) =
        send_raw(router, Method::GET, uri, "application/json", Vec::new()).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(kind.as_deref(), Some("application/x-ndjson"));
    String::from_utf8(body)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[tokio::test]
async fn snapshots_export_any_version_and_import_into_an_empty_dataset() {
    let router = server();
    let id = create(&router, "large").await;
    let items = format!("/v1/datasets/{id}/items");
    // 1500 items over two writes, so the export reads several pages.
    for range in [0..1000, 1000..1500] {
        let upsert: Vec<Value> = range
            .map(|n| json!({"input": format!("question {n}")}))
            .collect();
        let (status, body) = call(
            &router,
            OWNER,
            Method::POST,
            &items,
            Some(json!({"upsert": upsert})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    let latest = export(&router, &format!("/v1/datasets/{id}/snapshot")).await;
    assert_eq!(latest[0]["format"], "krusta.dataset");
    assert_eq!(latest[0]["version"], 2);
    assert_eq!(latest[0]["item_count"], 1500);
    assert_eq!(latest.len(), 1501);
    let first = export(&router, &format!("/v1/datasets/{id}/snapshot?version=1")).await;
    assert_eq!(first[0]["item_count"], 1000);
    assert_eq!(first.len(), 1001);

    // Import into an empty dataset: version 1, the same ids and contents.
    let copy = create(&router, "copy").await;
    let file = to_file(&latest).into_bytes();
    let uri = format!("/v1/datasets/{copy}/snapshot");
    let (status, body, _) = send_raw(
        &router,
        Method::POST,
        &uri,
        "application/x-ndjson",
        file.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"version": 1})
    );
    let copied = export(&router, &uri).await;
    assert_eq!(copied[0]["dataset"]["id"], copy.as_str());
    assert_eq!(copied[0]["item_count"], 1500);
    for (original, copied) in latest[1..].iter().zip(&copied[1..]) {
        assert_eq!(original["id"], copied["id"]);
        assert_eq!(original["input"], copied["input"]);
        assert_eq!(copied["version"], 1);
    }

    // A dataset that already has a version is a conflict.
    let (status, body, _) = send_raw(&router, Method::POST, &uri, "application/jsonl", file).await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "{}",
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test]
async fn invalid_snapshots_are_invalid_input() {
    let router = server();
    let id = create(&router, "faq").await;
    let uri = format!("/v1/datasets/{id}/snapshot");
    // No version to export yet, and a version above the latest.
    let (status, body) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let items = format!("/v1/datasets/{id}/items");
    let (status, _) = call(
        &router,
        OWNER,
        Method::POST,
        &items,
        Some(json!({"upsert": [{"input": "hi"}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("{uri}?version=2"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let empty = create(&router, "empty").await;
    let target = format!("/v1/datasets/{empty}/snapshot");
    let header = r#"{"format":"krusta.dataset","format_version":1}"#;
    for (content_type, body) in [
        ("text/plain", to_file(&export(&router, &uri).await)),
        ("application/x-ndjson", String::new()),
        ("application/x-ndjson", format!("{header}\n")),
        ("application/x-ndjson", "not json\n".to_owned()),
    ] {
        let (status, answer, _) = send_raw(
            &router,
            Method::POST,
            &target,
            content_type,
            body.into_bytes(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{content_type}: {}",
            String::from_utf8_lossy(&answer)
        );
    }
    // Nothing was imported.
    let (_, dataset) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("/v1/datasets/{empty}"),
        None,
    )
    .await;
    assert!(dataset.get("latest_version").is_none());
    let missing = "/v1/datasets/ds_missing/snapshot";
    let (status, _) = call(&router, OWNER, Method::GET, missing, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A [`MemoryDatasetStore`] that counts `list_items` calls and fails the call numbered
/// `fail_at` (counting from 1; `0` never fails).
struct CountingStore {
    inner: MemoryDatasetStore,
    list_calls: AtomicUsize,
    fail_at: AtomicUsize,
}

impl CountingStore {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryDatasetStore::default(),
            list_calls: AtomicUsize::new(0),
            fail_at: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.list_calls.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl DatasetStore for CountingStore {
    async fn create_dataset(&self, tenant: &TenantId, new: &NewDataset) -> Result<Dataset> {
        self.inner.create_dataset(tenant, new).await
    }
    async fn get_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<Option<Dataset>> {
        self.inner.get_dataset(tenant, id).await
    }
    async fn get_dataset_by_name(
        &self,
        tenant: &TenantId,
        name: &DatasetName,
    ) -> Result<Option<Dataset>> {
        self.inner.get_dataset_by_name(tenant, name).await
    }
    async fn list_datasets(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<Dataset>> {
        self.inner.list_datasets(tenant, page).await
    }
    async fn update_dataset(
        &self,
        tenant: &TenantId,
        id: &DatasetId,
        patch: &DatasetPatch,
    ) -> Result<Dataset> {
        self.inner.update_dataset(tenant, id, patch).await
    }
    async fn delete_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<()> {
        self.inner.delete_dataset(tenant, id).await
    }
    async fn write_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        write: &ItemWrite,
    ) -> Result<DatasetVersion> {
        self.inner.write_items(tenant, dataset, write).await
    }
    async fn import_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        items: &[NewItem],
    ) -> Result<DatasetVersion> {
        self.inner.import_items(tenant, dataset, items).await
    }
    async fn get_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        version: Option<DatasetVersion>,
    ) -> Result<Option<DatasetItem>> {
        self.inner.get_item(tenant, dataset, id, version).await
    }
    async fn list_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        version: Option<DatasetVersion>,
        filter: &ItemFilter,
        page: &PageRequest,
    ) -> Result<Page<DatasetItem>> {
        let call = self.list_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == self.fail_at.load(Ordering::SeqCst) {
            return Err(Error::backend("the store went away"));
        }
        self.inner
            .list_items(tenant, dataset, version, filter, page)
            .await
    }
    async fn item_history(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        page: &PageRequest,
    ) -> Result<Page<ItemRevision>> {
        self.inner.item_history(tenant, dataset, id, page).await
    }
    async fn list_versions(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        page: &PageRequest,
    ) -> Result<Page<VersionInfo>> {
        self.inner.list_versions(tenant, dataset, page).await
    }
    async fn hide_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<()> {
        self.inner.hide_item(tenant, dataset, id).await
    }
    async fn purge_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<PurgedSources> {
        self.inner.purge_item(tenant, dataset, id).await
    }
}

/// A server on `store` with a dataset of `pages` full pages of items of about `size`
/// bytes each; returns the router and the export URI.
async fn exporting(store: Arc<CountingStore>, pages: usize, size: usize) -> (Router, String) {
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .datasets(store)
        .build()
        .unwrap()
        .router();
    let id = create(&router, "big").await;
    let items = format!("/v1/datasets/{id}/items");
    let text = "x".repeat(size);
    for _ in 0..pages {
        let upsert: Vec<Value> = (0..1000).map(|_| json!({"input": text})).collect();
        let (status, body) = call(
            &router,
            OWNER,
            Method::POST,
            &items,
            Some(json!({"upsert": upsert})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    (router, format!("/v1/datasets/{id}/snapshot"))
}

fn get_snapshot(uri: &str) -> Request<Body> {
    request(OWNER, Method::GET, uri, None)
}

#[tokio::test]
async fn a_store_error_while_streaming_cuts_the_body() {
    let store = CountingStore::new();
    let (router, uri) = exporting(Arc::clone(&store), 2, 10).await;
    // The first page is read before answering; the second fails mid-stream.
    store.fail_at.store(store.calls() + 2, Ordering::SeqCst);
    let response = router.clone().oneshot(get_snapshot(&uri)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.into_body().collect().await.is_err());

    // A store that fails at once gets an error status.
    store.fail_at.store(store.calls() + 1, Ordering::SeqCst);
    let response = router.clone().oneshot(get_snapshot(&uri)).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
}

#[tokio::test]
async fn dropping_the_body_stops_the_export() {
    let store = CountingStore::new();
    // 5 pages of about 2 KiB items: far more than the channels hold.
    let (router, uri) = exporting(Arc::clone(&store), 5, 2048).await;
    let before = store.calls();
    let handles = Arc::strong_count(&store);
    let response = router.clone().oneshot(get_snapshot(&uri)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body();
    let first = body.frame().await.unwrap().unwrap();
    assert!(first.is_data());
    drop(body);

    // The pipeline stops: list_items is called no more, well short of the 5 pages.
    let mut seen = store.calls();
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let now = store.calls();
        if now == seen {
            break;
        }
        seen = now;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        store.calls(),
        seen,
        "the export kept reading after the client left"
    );
    assert!(seen - before < 5, "read {} pages", seen - before);
    // The paging task holds the store: it ended, rather than waiting forever.
    for _ in 0..100 {
        if Arc::strong_count(&store) == handles {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the paging task is still alive");
}
