//! The annotation queue routes (RFC 0017): queues, entries, assignment and reviews, for
//! tenant owners only, and tenant isolation.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{AnnotationQueue, EntryTarget, QueueEntry, ScoreFilter, ScoreRecord};
use krusta_core::id::{
    AnnotationQueueId, DatasetItemId, ExperimentId, ProjectId, ScoreId, TenantId, UserId,
};
use krusta_core::memory::{MemoryScoreStore, MemoryStore};
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::{Caller, Principal, PrincipalKey, ProjectRole};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::trace::TraceId;
use krusta_core::{Error, Result};
use krusta_server::{Authenticator, Server, TenancyMode};
use serde_json::{Value, json};
use tower::ServiceExt;

/// Reads the caller from its token, `<tenant>:<role>:<user>` (`owner` or `member`;
/// `project-owner` is an owner of one project only).
struct RoleAuth;

#[async_trait::async_trait]
impl Authenticator for RoleAuth {
    async fn authenticate(&self, headers: &HeaderMap) -> Result<RequestContext> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| Error::unauthorized("no token"))?;
        let mut parts = token.split(':');
        let (Some(tenant), Some(role), Some(user)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(Error::unauthorized("unknown token"));
        };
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
        let principal = if user == "robot" {
            // A kind of principal this version does not know.
            serde_json::from_value(json!({"type": "robot"})).unwrap()
        } else {
            Principal::User {
                user_id: UserId::try_from(user)?,
            }
        };
        Ok(RequestContext::new(
            Caller::new(Some(principal), scope).with_roles(roles),
        ))
    }
}

const MEMBER: Option<&str> = Some("acme:member:ana");
const OWNER: Option<&str> = Some("acme:owner:olga");
const OTHER_OWNER: Option<&str> = Some("acme:owner:otto");
const PROJECT_OWNER: Option<&str> = Some("acme:project-owner:olga");
const OTHER_TENANT: Option<&str> = Some("globex:owner:olga");
const ROBOT: Option<&str> = Some("acme:owner:robot");

fn router(scores: Option<Arc<MemoryScoreStore>>) -> Router {
    let mut builder = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .store(Arc::new(MemoryStore::default()));
    if let Some(scores) = scores {
        builder = builder.scores(scores);
    }
    builder.build().unwrap().router()
}

fn trace(n: u128) -> TraceId {
    TraceId::from_u128(n)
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

fn new_queue() -> Value {
    json!({
        "name": "support answers",
        "rubric": [
            {"name": "correct", "kind": {"type": "boolean"}, "required": true},
            {"name": "tone", "kind": {"type": "scale", "min": 1.0, "max": 5.0}},
            {"name": "note", "kind": {"type": "text"}}
        ]
    })
}

/// Creates a queue as `token` and returns its id.
async fn create(router: &Router, token: Option<&str>) -> String {
    let (status, body) = call(
        router,
        token,
        Method::POST,
        "/v1/annotation-queues",
        Some(new_queue()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

/// Adds `traces` to queue `id` as `token`.
async fn add(router: &Router, token: Option<&str>, id: &str, traces: &[u128]) -> StatusCode {
    let entries: Vec<Value> = traces
        .iter()
        .map(|n| json!({"trace_id": trace(*n)}))
        .collect();
    let (status, body) = call(
        router,
        token,
        Method::POST,
        &format!("/v1/annotation-queues/{id}/entries"),
        Some(json!({"entries": entries})),
    )
    .await;
    assert!(body.is_null() || status != StatusCode::NO_CONTENT, "{body}");
    status
}

fn review_body(correct: bool, tone: f64) -> Value {
    json!({"answers": [
        {"field": "correct", "value": {"type": "boolean", "value": correct}},
        {"field": "tone", "value": {"type": "scale", "value": tone}, "comment": "warm"}
    ]})
}

#[tokio::test]
async fn owners_create_list_read_and_delete_queues() {
    let router = router(Some(Arc::new(MemoryScoreStore::default())));
    let id = create(&router, OWNER).await;
    let (status, queue) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("/v1/annotation-queues/{id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(queue["tenant_id"], "acme");
    assert_eq!(queue["name"], "support answers");
    assert_eq!(queue["rubric"][1]["kind"]["type"], "scale");

    let (status, page) = call(&router, OWNER, Method::GET, "/v1/annotation-queues", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["items"][0]["id"], id.as_str());

    let path = format!("/v1/annotation-queues/{id}");
    let (status, _) = call(&router, OWNER, Method::DELETE, &path, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, body) = call(&router, OWNER, Method::GET, &path, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], "not_found");
    // Deleting again is fine.
    let (status, _) = call(&router, OWNER, Method::DELETE, &path, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn bad_queues_and_batches_are_invalid_input() {
    let router = router(Some(Arc::new(MemoryScoreStore::default())));
    let (status, body) = call(
        &router,
        OWNER,
        Method::POST,
        "/v1/annotation-queues",
        Some(json!({"name": "empty", "rubric": []})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_input");
    let (status, _) = call(
        &router,
        OWNER,
        Method::POST,
        "/v1/annotation-queues",
        Some(json!({"name": "q", "rubric": [], "surprise": 1})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "unknown fields are refused"
    );

    let id = create(&router, OWNER).await;
    assert_eq!(add(&router, OWNER, &id, &[]).await, StatusCode::BAD_REQUEST);
    assert_eq!(
        add(&router, OWNER, &id, &[1, 1]).await,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        add(&router, OWNER, "aq_missing", &[1]).await,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn entries_are_added_listed_by_status_and_assigned() {
    let router = router(Some(Arc::new(MemoryScoreStore::default())));
    let id = create(&router, OWNER).await;
    assert_eq!(
        add(&router, OWNER, &id, &[1, 2]).await,
        StatusCode::NO_CONTENT
    );
    let entries = format!("/v1/annotation-queues/{id}/entries");
    let (status, page) = call(&router, OWNER, Method::GET, &entries, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    assert_eq!(page["items"][0]["status"], "needs_review");

    let assignee = format!("{entries}/{}/assignee", trace(2));
    let (status, _) = call(
        &router,
        OWNER,
        Method::PUT,
        &assignee,
        Some(json!({"assigned_to": "user:bea"})),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, page) = call(&router, OWNER, Method::GET, &entries, None).await;
    assert_eq!(page["items"][1]["assigned_to"], "user:bea");
    let (status, _) = call(&router, OWNER, Method::PUT, &assignee, Some(json!({}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, page) = call(&router, OWNER, Method::GET, &entries, None).await;
    assert_eq!(
        page["items"][1].get("assigned_to"),
        None,
        "`{{}}` clears it"
    );
    let (status, _) = call(
        &router,
        OWNER,
        Method::PUT,
        &format!("{entries}/{}/assignee", trace(9)),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, page) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("{entries}?status=reviewed"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["items"], json!([]));
    let (status, _) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("{entries}?limit=1"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn a_review_writes_the_reviewers_scores_and_replaces_them() {
    let scores = Arc::new(MemoryScoreStore::default());
    let router = router(Some(scores.clone()));
    let id = create(&router, OWNER).await;
    add(&router, OWNER, &id, &[1]).await;
    let review = format!("/v1/annotation-queues/{id}/entries/{}/review", trace(1));

    let (status, entry) = call(
        &router,
        OWNER,
        Method::POST,
        &review,
        Some(review_body(true, 4.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{entry}");
    assert_eq!(entry["status"], "reviewed");
    assert_eq!(entry["reviewed_by"], "user:olga");
    assert!(entry["reviewed_at"].is_i64());

    let acme = TenantId::try_from("acme").unwrap();
    let mut filter = ScoreFilter::default();
    filter.queue_id = Some(id.as_str().try_into().unwrap());
    let stored = |filter: ScoreFilter| {
        let scores = scores.clone();
        let acme = acme.clone();
        async move {
            scores
                .list_scores(&acme, &filter, &PageRequest::first(10))
                .await
                .unwrap()
                .items
        }
    };
    let first = stored(filter.clone()).await;
    assert_eq!(first.len(), 2);
    let tone = first
        .iter()
        .find(|r| r.score.scorer.as_str() == "tone")
        .unwrap();
    assert_eq!(tone.score.value.get(), 0.75);
    assert_eq!(tone.comment.as_deref(), Some("warm"));
    assert_eq!(tone.author.as_ref().unwrap().as_str(), "user:olga");

    // Another owner reviews too; the first reviewer then answers only the required field.
    let (status, _) = call(
        &router,
        OTHER_OWNER,
        Method::POST,
        &review,
        Some(review_body(false, 1.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        &router,
        OWNER,
        Method::POST,
        &review,
        Some(json!({"answers": [{"field": "correct", "value": {"type": "boolean", "value": false}}]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let after = stored(filter).await;
    let mut by: Vec<(String, String)> = after
        .iter()
        .map(|r| {
            (
                r.author.as_ref().unwrap().as_str().to_owned(),
                r.score.scorer.as_str().to_owned(),
            )
        })
        .collect();
    by.sort();
    assert_eq!(
        by,
        [
            ("user:olga".to_owned(), "correct".to_owned()),
            ("user:otto".to_owned(), "correct".to_owned()),
            ("user:otto".to_owned(), "tone".to_owned()),
        ],
        "the left-out field does not linger; the other reviewer's scores stay"
    );
}

#[tokio::test]
async fn reviews_that_do_not_fit_write_nothing() {
    let scores = Arc::new(MemoryScoreStore::default());
    let router = router(Some(scores.clone()));
    let id = create(&router, OWNER).await;
    add(&router, OWNER, &id, &[1]).await;
    let review = format!("/v1/annotation-queues/{id}/entries/{}/review", trace(1));
    for body in [
        // Off the scale.
        review_body(true, 9.0),
        // The required field is missing.
        json!({"answers": [{"field": "tone", "value": {"type": "scale", "value": 3.0}}]}),
        // Not a field of the rubric.
        json!({"answers": [
            {"field": "correct", "value": {"type": "boolean", "value": true}},
            {"field": "speed", "value": {"type": "boolean", "value": true}}
        ]}),
    ] {
        let (status, error) = call(&router, OWNER, Method::POST, &review, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
        assert_eq!(error["error"]["code"], "invalid_input");
    }
    let (status, _) = call(
        &router,
        OWNER,
        Method::POST,
        &format!("/v1/annotation-queues/{id}/entries/{}/review", trace(2)),
        Some(review_body(true, 3.0)),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "a trace not in the queue");
    let acme = TenantId::try_from("acme").unwrap();
    let left = scores
        .list_scores(&acme, &ScoreFilter::default(), &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(left.items, Vec::new());
    let (_, page) = call(
        &router,
        OWNER,
        Method::GET,
        &format!("/v1/annotation-queues/{id}/entries"),
        None,
    )
    .await;
    assert_eq!(page["items"][0]["status"], "needs_review");
}

#[tokio::test]
async fn queues_are_for_tenant_owners_of_their_tenant() {
    let router = router(Some(Arc::new(MemoryScoreStore::default())));
    let id = create(&router, OWNER).await;
    let queue = format!("/v1/annotation-queues/{id}");
    for token in [MEMBER, PROJECT_OWNER] {
        for (method, uri, body) in [
            (Method::GET, "/v1/annotation-queues".to_owned(), None),
            (
                Method::POST,
                "/v1/annotation-queues".to_owned(),
                Some(new_queue()),
            ),
            (Method::GET, queue.clone(), None),
            (Method::DELETE, queue.clone(), None),
            (
                Method::POST,
                format!("{queue}/entries/{}/review", trace(1)),
                Some(review_body(true, 3.0)),
            ),
        ] {
            let (status, body) = call(&router, token, method, &uri, body).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri}");
            assert_eq!(body["error"]["code"], "policy_denied");
        }
    }
    // Refused before the body or query is read: a malformed one is still 403.
    let (status, _) = call(
        &router,
        MEMBER,
        Method::GET,
        &format!("{queue}/entries?limit=abc"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call(
        &router,
        MEMBER,
        Method::POST,
        &format!("{queue}/entries"),
        Some(json!([1])),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call(&router, None, Method::GET, "/v1/annotation-queues", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Another tenant's owner sees nothing of it.
    let (status, page) = call(
        &router,
        OTHER_TENANT,
        Method::GET,
        "/v1/annotation-queues",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["items"], json!([]));
    let (status, _) = call(&router, OTHER_TENANT, Method::GET, &queue, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        add(&router, OTHER_TENANT, &id, &[1]).await,
        StatusCode::NOT_FOUND
    );
    let (status, _) = call(&router, OTHER_TENANT, Method::DELETE, &queue, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(&router, OWNER, Method::GET, &queue, None).await;
    assert_eq!(status, StatusCode::OK, "another tenant cannot delete it");
}

#[tokio::test]
async fn an_unknown_principal_cannot_review() {
    let router = router(Some(Arc::new(MemoryScoreStore::default())));
    let id = create(&router, OWNER).await;
    add(&router, OWNER, &id, &[1]).await;
    let (status, body) = call(
        &router,
        ROBOT,
        Method::POST,
        &format!("/v1/annotation-queues/{id}/entries/{}/review", trace(1)),
        Some(review_body(true, 3.0)),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(body["error"]["code"], "policy_denied");
}

#[tokio::test]
async fn without_a_score_store_the_routes_are_unsupported() {
    let router = router(None);
    let (status, body) = call(&router, OWNER, Method::GET, "/v1/annotation-queues", None).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["error"]["code"], "unsupported");
}

/// With authentication off (`krusta dev`) there is no principal: anyone may use the
/// queues, and a review has no reviewer.
#[tokio::test]
async fn without_authentication_reviews_are_anonymous() {
    let router = Server::builder()
        .store(Arc::new(MemoryStore::default()))
        .scores(Arc::new(MemoryScoreStore::default()))
        .build()
        .unwrap()
        .router();
    let id = create(&router, None).await;
    assert_eq!(add(&router, None, &id, &[1]).await, StatusCode::NO_CONTENT);
    let (status, entry) = call(
        &router,
        None,
        Method::POST,
        &format!("/v1/annotation-queues/{id}/entries/{}/review", trace(1)),
        Some(review_body(true, 3.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{entry}");
    assert_eq!(entry["status"], "reviewed");
    assert_eq!(entry.get("reviewed_by"), None);
}

/// A memory score store whose queue is deleted right after each review is written, as if
/// another owner deleted it at that moment.
struct DeletedAfterReview(MemoryScoreStore);

#[async_trait::async_trait]
impl ScoreStore for DeletedAfterReview {
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()> {
        self.0.put_scores(tenant, scores).await
    }
    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>> {
        self.0.get_score(tenant, id).await
    }
    async fn list_scores(
        &self,
        tenant: &TenantId,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        self.0.list_scores(tenant, filter, page).await
    }
    async fn replace_score(&self, score: &ScoreRecord) -> Result<()> {
        self.0.replace_score(score).await
    }
    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()> {
        self.0.delete_score(tenant, id).await
    }
    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()> {
        self.0.delete_experiment_scores(tenant, experiment).await
    }
    async fn delete_item_scores(
        &self,
        tenant: &TenantId,
        experiments: &[ExperimentId],
        item: &DatasetItemId,
    ) -> Result<()> {
        self.0.delete_item_scores(tenant, experiments, item).await
    }
    async fn put_queue(&self, queue: &AnnotationQueue) -> Result<()> {
        self.0.put_queue(queue).await
    }
    async fn get_queue(
        &self,
        tenant: &TenantId,
        id: &AnnotationQueueId,
    ) -> Result<Option<AnnotationQueue>> {
        self.0.get_queue(tenant, id).await
    }
    async fn add_to_queue(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        traces: &[EntryTarget],
    ) -> Result<()> {
        self.0.add_to_queue(tenant, queue, traces).await
    }
    async fn get_queue_entry(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
    ) -> Result<Option<QueueEntry>> {
        self.0.get_queue_entry(tenant, queue, trace).await
    }
    async fn submit_review(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        reviewer: Option<&PrincipalKey>,
        scores: &[ScoreRecord],
    ) -> Result<()> {
        self.0
            .submit_review(tenant, queue, trace, reviewer, scores)
            .await?;
        self.0.delete_queue(tenant, queue).await
    }
}

/// The review is written before the queue goes away, so it answers the entry as it was
/// marked, not an error.
#[tokio::test]
async fn a_review_answers_its_entry_when_the_queue_goes_away() {
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .store(Arc::new(MemoryStore::default()))
        .scores(Arc::new(DeletedAfterReview(MemoryScoreStore::default())))
        .build()
        .unwrap()
        .router();
    let id = create(&router, OWNER).await;
    add(&router, OWNER, &id, &[1]).await;
    let (status, entry) = call(
        &router,
        OWNER,
        Method::POST,
        &format!("/v1/annotation-queues/{id}/entries/{}/review", trace(1)),
        Some(review_body(true, 3.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{entry}");
    assert_eq!(entry["status"], "reviewed");
    assert_eq!(entry["reviewed_by"], "user:olga");
    assert!(entry["reviewed_at"].is_i64());
    assert_eq!(entry["trace_id"], json!(trace(1)));
}
