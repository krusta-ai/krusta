//! Experiment routes (RFC 0017, "HTTP routes"): read, list, cancel, delete and compare
//! experiments and read their item results, for tenant owners only, in the caller's
//! tenant.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use krusta_core::claim::ClaimTtl;
use krusta_core::connector::{ExperimentStore, ScoreStore};
use krusta_core::dataset::DatasetVersion;
use krusta_core::experiment::{
    CreateExperimentRequest, Experiment, ExperimentClaimOutcome, ExperimentStatus,
    ExperimentTarget, ItemResult, ItemStatus,
};
use krusta_core::feedback::{ScoreFilter, ScoreRecord, ScoreSource, ScoreTarget};
use krusta_core::id::{
    AgentId, DatasetId, DatasetItemId, ExperimentId, ProjectId, ScorerName, TenantId, UserId,
    WorkerId,
};
use krusta_core::memory::{MemoryExperimentStore, MemoryScoreStore};
use krusta_core::page::PageRequest;
use krusta_core::principal::{Caller, Principal, ProjectRole};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::score::{Score, ScoreDirection, ScoreResult, ScoreValue, ScorerKind};
use krusta_core::time::Timestamp;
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

const OWNER: Option<&str> = Some("acme:owner");

struct Fixture {
    router: Router,
    store: Arc<MemoryExperimentStore>,
    scores: Arc<MemoryScoreStore>,
}

fn fixture() -> Fixture {
    let store = Arc::new(MemoryExperimentStore::new());
    let scores = Arc::new(MemoryScoreStore::new());
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .experiments(Arc::clone(&store) as Arc<dyn ExperimentStore>)
        .scores(Arc::clone(&scores) as Arc<dyn ScoreStore>)
        .build()
        .unwrap()
        .router();
    Fixture {
        router,
        store,
        scores,
    }
}

fn acme() -> TenantId {
    TenantId::try_from("acme").unwrap()
}

fn dataset(id: &str) -> DatasetId {
    DatasetId::try_from(id).unwrap()
}

fn item(id: &str) -> DatasetItemId {
    DatasetItemId::try_from(id).unwrap()
}

fn exact_match() -> ScorerName {
    ScorerName::from_static("exact_match")
}

/// Creates a pending experiment of `tenant` on `dataset` and moves it to `status`.
async fn seed(
    store: &MemoryExperimentStore,
    tenant: &TenantId,
    dataset_id: &DatasetId,
    status: ExperimentStatus,
) -> Experiment {
    let request = CreateExperimentRequest::new(
        "support-v2",
        dataset_id.clone(),
        ExperimentTarget::agent(AgentId::try_from("support").unwrap()),
        vec![exact_match()],
    );
    let experiment = Experiment::from_request(
        tenant.clone(),
        ExperimentId::generate(),
        request,
        DatasetVersion::FIRST,
    );
    store.create_experiment(&experiment).await.unwrap();
    let id = &experiment.id;
    if status != ExperimentStatus::Pending {
        let moved = store
            .transition_experiment(
                tenant,
                id,
                ExperimentStatus::Pending,
                ExperimentStatus::Running,
                None,
            )
            .await
            .unwrap();
        assert!(moved);
    }
    if status.is_terminal() {
        let moved = store
            .transition_experiment(tenant, id, ExperimentStatus::Running, status, None)
            .await
            .unwrap();
        assert!(moved);
    }
    store.get_experiment(tenant, id).await.unwrap().unwrap()
}

fn score(value: f64) -> Score {
    Score::new(
        exact_match(),
        ScoreValue::try_from(value).unwrap(),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
    )
}

/// Stores the result of `item_id` in a running `experiment`, with one score, and its
/// score record.
async fn record(fixture: &Fixture, experiment: &Experiment, item_id: &str, value: f64) {
    let mut result = ItemResult::new(
        experiment.id.clone(),
        item(item_id),
        DatasetVersion::FIRST,
        ItemStatus::Completed,
    );
    result.output = Some(json!("Hello!"));
    result.scores = vec![ScoreResult::Scored(score(value))];
    fixture
        .store
        .put_item_result(&experiment.tenant_id, &result)
        .await
        .unwrap();
    let target = ScoreTarget::ExperimentItem {
        experiment_id: experiment.id.clone(),
        item_id: item(item_id),
        trace_id: None,
        run_id: None,
    };
    let record = ScoreRecord::new(
        experiment.tenant_id.clone(),
        target,
        ScoreSource::Experiment,
        score(value),
        None,
        Timestamp::now(),
    )
    .unwrap();
    fixture
        .scores
        .put_scores(&experiment.tenant_id, &[record])
        .await
        .unwrap();
}

/// Moves a running experiment to `completed`.
async fn complete(store: &MemoryExperimentStore, experiment: &Experiment) {
    let moved = store
        .transition_experiment(
            &experiment.tenant_id,
            &experiment.id,
            ExperimentStatus::Running,
            ExperimentStatus::Completed,
            None,
        )
        .await
        .unwrap();
    assert!(moved);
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

async fn experiment_scores(fixture: &Fixture, experiment: &Experiment) -> usize {
    let mut filter = ScoreFilter::default();
    filter.experiment_id = Some(experiment.id.clone());
    fixture
        .scores
        .list_scores(&experiment.tenant_id, &filter, &PageRequest::default())
        .await
        .unwrap()
        .items
        .len()
}

#[tokio::test]
async fn experiments_are_listed_read_and_their_items_listed() {
    let fixture = fixture();
    let router = &fixture.router;
    let faq = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_faq"),
        ExperimentStatus::Running,
    )
    .await;
    let other = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_other"),
        ExperimentStatus::Pending,
    )
    .await;
    record(&fixture, &faq, "dsi_b", 1.0).await;
    record(&fixture, &faq, "dsi_a", 0.0).await;

    let (status, body) = call(router, OWNER, Method::GET, "/v1/experiments", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let ids: Vec<&str> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|experiment| experiment["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&faq.id.as_str()) && ids.contains(&other.id.as_str()));

    let uri = "/v1/experiments?dataset_id=ds_faq&limit=1";
    let (status, body) = call(router, OWNER, Method::GET, uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["items"].as_array().unwrap().len(), 1);
    assert_eq!(body["items"][0]["id"], faq.id.as_str());

    let uri = format!("/v1/experiments/{}", faq.id);
    let (status, body) = call(router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "running");
    assert_eq!(body["dataset_id"], "ds_faq");

    // Results by item id, each with its scores and output, a page at a time.
    let uri = format!("/v1/experiments/{}/items?limit=1", faq.id);
    let (status, body) = call(router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["items"][0]["item_id"], "dsi_a");
    assert_eq!(body["items"][0]["output"], "Hello!");
    assert_eq!(body["items"][0]["scores"][0]["value"], 0.0);
    let cursor = body["next_cursor"].as_str().unwrap();
    let uri = format!("/v1/experiments/{}/items?cursor={cursor}", faq.id);
    let (status, body) = call(router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["items"][0]["item_id"], "dsi_b");
    assert!(body["next_cursor"].is_null());
}

#[tokio::test]
async fn unknown_experiments_are_not_found() {
    let fixture = fixture();
    let router = &fixture.router;
    for (method, uri) in [
        (Method::GET, "/v1/experiments/exp_missing"),
        (Method::GET, "/v1/experiments/exp_missing/items"),
        (Method::POST, "/v1/experiments/exp_missing/cancel"),
    ] {
        let (status, body) = call(router, OWNER, method.clone(), uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}: {body}");
        assert_eq!(body["error"]["code"], "not_found");
    }
    // A delete is idempotent.
    let uri = "/v1/experiments/exp_missing";
    let (status, _) = call(router, OWNER, Method::DELETE, uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn a_cancel_flags_a_live_experiment_and_refuses_a_finished_one() {
    let fixture = fixture();
    let router = &fixture.router;
    let running = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let uri = format!("/v1/experiments/{}/cancel", running.id);
    let (status, body) = call(router, OWNER, Method::POST, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancel_requested"], true);
    // The status is the runner's to change, when it sees the flag.
    assert_eq!(body["status"], "running");
    let stored = fixture
        .store
        .get_experiment(&acme(), &running.id)
        .await
        .unwrap()
        .unwrap();
    assert!(stored.cancel_requested);

    let done = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Completed,
    )
    .await;
    let uri = format!("/v1/experiments/{}/cancel", done.id);
    let (status, body) = call(router, OWNER, Method::POST, &uri, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "conflict");
    let stored = fixture
        .store
        .get_experiment(&acme(), &done.id)
        .await
        .unwrap()
        .unwrap();
    assert!(!stored.cancel_requested);
}

#[tokio::test]
async fn a_delete_removes_the_experiment_its_results_and_its_scores() {
    let fixture = fixture();
    let router = &fixture.router;
    let experiment = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    record(&fixture, &experiment, "dsi_a", 1.0).await;
    complete(&fixture.store, &experiment).await;
    assert_eq!(experiment_scores(&fixture, &experiment).await, 1);

    let uri = format!("/v1/experiments/{}", experiment.id);
    let (status, body) = call(router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, _) = call(router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let results = fixture
        .store
        .list_item_results(&acme(), &experiment.id, &PageRequest::default())
        .await
        .unwrap();
    assert_eq!(results.items, []);
    assert_eq!(experiment_scores(&fixture, &experiment).await, 0);
}

#[tokio::test]
async fn a_delete_waits_for_a_live_lease_but_not_for_a_lapsed_one() {
    let fixture = fixture();
    let router = &fixture.router;
    let live = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let claimed = fixture
        .store
        .claim_experiment(&acme(), &live.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap();
    assert!(matches!(claimed, ExperimentClaimOutcome::Claimed(_)));
    let uri = format!("/v1/experiments/{}", live.id);
    let (status, body) = call(router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "conflict");
    let (status, _) = call(router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK);

    // The server that ran it stopped: its lease lapsed, so nothing runs it any more.
    let lapsed = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let short = ClaimTtl::MIN;
    fixture
        .store
        .claim_experiment(&acme(), &lapsed.id, &WorkerId::generate(), short)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let uri = format!("/v1/experiments/{}", lapsed.id);
    let (status, body) = call(router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, _) = call(router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // One that never got a lease (its server died before claiming it) is deleted too.
    let pending = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Pending,
    )
    .await;
    let uri = format!("/v1/experiments/{}", pending.id);
    let (status, body) = call(router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test]
async fn experiments_are_compared_against_a_baseline() {
    let fixture = fixture();
    let router = &fixture.router;
    let baseline = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let candidate = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    record(&fixture, &baseline, "dsi_a", 0.0).await;
    record(&fixture, &candidate, "dsi_a", 1.0).await;

    let body = json!({"baseline": baseline.id, "experiments": [candidate.id]});
    let uri = "/v1/experiments/compare";
    let (status, answer) = call(router, OWNER, Method::POST, uri, Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["baseline"], baseline.id.as_str());
    assert_eq!(answer["experiments"].as_array().unwrap().len(), 2);

    for body in [
        json!({"baseline": baseline.id, "experiments": []}),
        json!({"baseline": baseline.id, "experiments": [baseline.id]}),
        json!({"baseline": baseline.id, "experiments": [candidate.id], "limit": 0}),
        json!({"baseline": baseline.id}),
    ] {
        let (status, answer) = call(router, OWNER, Method::POST, uri, Some(body.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
        assert_eq!(answer["error"]["code"], "invalid_input");
    }
    let body = json!({"baseline": baseline.id, "experiments": ["exp_missing"]});
    let (status, answer) = call(router, OWNER, Method::POST, uri, Some(body)).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{answer}");
}

#[tokio::test]
async fn invalid_requests_are_invalid_input() {
    let fixture = fixture();
    let router = &fixture.router;
    for uri in [
        "/v1/experiments?limit=0",
        "/v1/experiments?dataset_id=",
        "/v1/experiments?cursor=nonsense",
        "/v1/experiments/exp_1/items?limit=100000",
    ] {
        let (status, body) = call(router, OWNER, Method::GET, uri, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["error"]["code"], "invalid_input", "{uri}");
    }
}

#[tokio::test]
async fn only_tenant_owners_may_use_experiments() {
    let fixture = fixture();
    let router = &fixture.router;
    let experiment = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let id = &experiment.id;
    let requests = [
        (Method::GET, "/v1/experiments".to_owned(), None),
        (Method::GET, format!("/v1/experiments/{id}"), None),
        (Method::DELETE, format!("/v1/experiments/{id}"), None),
        (Method::POST, format!("/v1/experiments/{id}/cancel"), None),
        (Method::GET, format!("/v1/experiments/{id}/items"), None),
        (
            Method::POST,
            "/v1/experiments/compare".to_owned(),
            Some(json!({"baseline": id, "experiments": ["exp_2"]})),
        ),
        // Refused before the query or body is read.
        (Method::GET, "/v1/experiments?limit=0".to_owned(), None),
        (
            Method::POST,
            "/v1/experiments/compare".to_owned(),
            Some(json!([1])),
        ),
    ];
    for token in ["acme:member", "acme:project-owner"] {
        for (method, uri, body) in &requests {
            let (status, answer) =
                call(router, Some(token), method.clone(), uri, body.clone()).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{token} {method} {uri}");
            assert_eq!(
                answer["error"]["code"], "policy_denied",
                "{token} {method} {uri}"
            );
        }
    }
    // Nothing changed.
    let stored = fixture
        .store
        .get_experiment(&acme(), id)
        .await
        .unwrap()
        .unwrap();
    assert!(!stored.cancel_requested);
    let (status, _) = call(router, None, Method::GET, "/v1/experiments", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn tenants_do_not_see_each_others_experiments() {
    let fixture = fixture();
    let router = &fixture.router;
    let experiment = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    record(&fixture, &experiment, "dsi_a", 1.0).await;
    let id = &experiment.id;
    let globex = Some("globex:owner");

    let (status, body) = call(router, globex, Method::GET, "/v1/experiments", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["items"], json!([]));
    for (method, uri) in [
        (Method::GET, format!("/v1/experiments/{id}")),
        (Method::GET, format!("/v1/experiments/{id}/items")),
        (Method::POST, format!("/v1/experiments/{id}/cancel")),
    ] {
        let (status, _) = call(router, globex, method.clone(), &uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}");
    }
    let body = json!({"baseline": id, "experiments": [id.as_str().replace("exp_", "exp_x")]});
    let (status, _) = call(
        router,
        globex,
        Method::POST,
        "/v1/experiments/compare",
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // A delete from another tenant answers like an unknown id and deletes nothing.
    let uri = format!("/v1/experiments/{id}");
    let (status, _) = call(router, globex, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let stored = fixture.store.get_experiment(&acme(), id).await.unwrap();
    assert!(stored.is_some_and(|stored| !stored.cancel_requested));
    assert_eq!(experiment_scores(&fixture, &experiment).await, 1);
}

#[tokio::test]
async fn without_auth_anyone_may_use_experiments() {
    let store = Arc::new(MemoryExperimentStore::new());
    let router = Server::builder()
        .experiments(Arc::clone(&store) as Arc<dyn ExperimentStore>)
        .build()
        .unwrap()
        .router();
    let experiment = seed(
        &store,
        &TenantId::local(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let uri = format!("/v1/experiments/{}", experiment.id);
    let (status, body) = call(&router, None, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["id"], experiment.id.as_str());
}

#[tokio::test]
async fn a_server_without_an_experiment_store_answers_unsupported() {
    let router = Server::builder().build().unwrap().router();
    for (method, uri) in [
        (Method::GET, "/v1/experiments"),
        (Method::GET, "/v1/experiments/exp_1"),
        (Method::DELETE, "/v1/experiments/exp_1"),
        (Method::POST, "/v1/experiments/exp_1/cancel"),
        (Method::GET, "/v1/experiments/exp_1/items"),
    ] {
        let (status, body) = call(&router, None, method.clone(), uri, None).await;
        assert_eq!(
            status,
            StatusCode::NOT_IMPLEMENTED,
            "{method} {uri}: {body}"
        );
        assert_eq!(body["error"]["code"], "unsupported");
    }
    let body = json!({"baseline": "exp_1", "experiments": ["exp_2"]});
    let (status, _) = call(
        &router,
        None,
        Method::POST,
        "/v1/experiments/compare",
        Some(body),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
}
