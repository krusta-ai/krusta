//! Experiment routes (RFC 0017, "HTTP routes"): read, list, cancel, delete and compare
//! experiments and read their item results, for tenant owners only, in the caller's
//! tenant.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use krusta_core::claim::ClaimTtl;
use krusta_core::connector::{ExperimentStore, ScoreStore};
use krusta_core::dataset::DatasetVersion;
use krusta_core::experiment::{
    CreateExperimentRequest, Experiment, ExperimentClaimOutcome, ExperimentError, ExperimentStatus,
    ExperimentSummary, ExperimentTarget, ItemResult, ItemStatus, MAX_EXPERIMENT_BATCH,
    PurgedResults,
};
use krusta_core::feedback::{ScoreFilter, ScoreRecord, ScoreSource, ScoreTarget};
use krusta_core::id::{
    AgentId, DatasetId, DatasetItemId, ExperimentId, ProjectId, ScoreId, ScorerName, TenantId,
    UserId, WorkerId,
};
use krusta_core::memory::{MemoryExperimentStore, MemoryScoreStore};
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::{Caller, Principal, ProjectRole};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::score::{Score, ScoreDirection, ScoreResult, ScoreValue, ScorerKind};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use krusta_server::{Authenticator, RecoveryConfig, Server, TenancyMode};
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
    // The memory store reads the wall clock: 20 ms is far past a 1 ms lease.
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
        (
            Method::POST,
            "/v1/experiments".to_owned(),
            Some(json!({"name": "start"})),
        ),
        (Method::GET, format!("/v1/experiments/{id}/events"), None),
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

/// Wraps the memory stores with faults: `delete_experiment` and
/// `delete_experiment_scores` fail as many times as asked, and `claim_experiment` may
/// answer an error.
#[derive(Default)]
struct Faulty {
    experiments: MemoryExperimentStore,
    scores: MemoryScoreStore,
    failed_deletes: AtomicUsize,
    failed_score_deletes: AtomicUsize,
    claim_error: Mutex<Option<ErrorCode>>,
    /// Completes a running experiment just before a claim, as if it finished between the
    /// route's read and its claim.
    finish_on_claim: AtomicBool,
    /// Once, right after the read of an experiment that follows this many reads: stores
    /// the result and completes the experiment, as if both happened between an event
    /// stream's status read and its result read.
    finish_after_read: Mutex<Option<(usize, ItemResult)>>,
}

fn injected() -> Error {
    Error::backend(std::io::Error::other("injected fault"))
}

/// Takes one of the failures left in `count`, if any.
fn take(count: &AtomicUsize) -> bool {
    let mut left = count.load(Ordering::SeqCst);
    while left > 0 {
        match count.compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return true,
            Err(now) => left = now,
        }
    }
    false
}

#[async_trait::async_trait]
impl ExperimentStore for Faulty {
    async fn create_experiment(&self, experiment: &Experiment) -> Result<()> {
        self.experiments.create_experiment(experiment).await
    }
    async fn transition_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        from: ExperimentStatus,
        to: ExperimentStatus,
        error: Option<&ExperimentError>,
    ) -> Result<bool> {
        self.experiments
            .transition_experiment(tenant, id, from, to, error)
            .await
    }
    async fn update_experiment_summary(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        summary: &ExperimentSummary,
    ) -> Result<bool> {
        self.experiments
            .update_experiment_summary(tenant, id, summary)
            .await
    }
    async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        self.experiments.request_cancel(tenant, id).await
    }
    async fn claim_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ExperimentClaimOutcome> {
        let code = *self.claim_error.lock().unwrap();
        if let Some(code) = code {
            return Err(Error::new(code, "injected claim error"));
        }
        if self.finish_on_claim.load(Ordering::SeqCst) {
            self.experiments
                .transition_experiment(
                    tenant,
                    id,
                    ExperimentStatus::Running,
                    ExperimentStatus::Completed,
                    None,
                )
                .await?;
        }
        self.experiments
            .claim_experiment(tenant, id, owner, ttl)
            .await
    }
    async fn get_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
    ) -> Result<Option<Experiment>> {
        let read = self.experiments.get_experiment(tenant, id).await?;
        let last = {
            let mut pending = self
                .finish_after_read
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match pending.as_mut() {
                Some((skip, _)) if *skip > 0 => {
                    *skip -= 1;
                    None
                }
                _ => pending.take().map(|(_, result)| result),
            }
        };
        if let Some(result) = last {
            self.experiments.put_item_result(tenant, &result).await?;
            self.experiments
                .transition_experiment(
                    tenant,
                    id,
                    ExperimentStatus::Running,
                    ExperimentStatus::Completed,
                    None,
                )
                .await?;
        }
        Ok(read)
    }
    async fn list_experiments(
        &self,
        tenant: &TenantId,
        dataset: Option<&DatasetId>,
        page: &PageRequest,
    ) -> Result<Page<Experiment>> {
        self.experiments
            .list_experiments(tenant, dataset, page)
            .await
    }
    async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        if take(&self.failed_deletes) {
            return Err(injected());
        }
        self.experiments.delete_experiment(tenant, id).await
    }
    async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64> {
        self.experiments.put_item_result(tenant, result).await
    }
    async fn list_item_results(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        page: &PageRequest,
    ) -> Result<Page<ItemResult>> {
        self.experiments
            .list_item_results(tenant, experiment, page)
            .await
    }
    async fn item_results_since(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        after_seq: u64,
        limit: u32,
    ) -> Result<Vec<ItemResult>> {
        self.experiments
            .item_results_since(tenant, experiment, after_seq, limit)
            .await
    }
    async fn purge_item_results(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<PurgedResults> {
        self.experiments
            .purge_item_results(tenant, dataset, item)
            .await
    }
    async fn drop_purge_tombstones(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<()> {
        self.experiments
            .drop_purge_tombstones(tenant, dataset, item)
            .await
    }
}

/// The score store of [`Faulty`], as its own type.
struct FaultyScores(Arc<Faulty>);

#[async_trait::async_trait]
impl ScoreStore for FaultyScores {
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()> {
        self.0.scores.put_scores(tenant, scores).await
    }
    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>> {
        self.0.scores.get_score(tenant, id).await
    }
    async fn list_scores(
        &self,
        tenant: &TenantId,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        self.0.scores.list_scores(tenant, filter, page).await
    }
    async fn replace_score(&self, score: &ScoreRecord) -> Result<()> {
        self.0.scores.replace_score(score).await
    }
    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()> {
        self.0.scores.delete_score(tenant, id).await
    }
    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()> {
        if take(&self.0.failed_score_deletes) {
            return Err(injected());
        }
        self.0
            .scores
            .delete_experiment_scores(tenant, experiment)
            .await
    }
    async fn delete_item_scores(
        &self,
        tenant: &TenantId,
        experiments: &[ExperimentId],
        item: &DatasetItemId,
    ) -> Result<()> {
        self.0
            .scores
            .delete_item_scores(tenant, experiments, item)
            .await
    }
}

/// A router over [`Faulty`] stores, and the stores.
fn faulty() -> (Router, Arc<Faulty>) {
    let stores = Arc::new(Faulty::default());
    let router = Server::builder()
        .auth(Arc::new(RoleAuth))
        .tenancy(TenancyMode::Multi)
        .experiments(Arc::clone(&stores) as Arc<dyn ExperimentStore>)
        .scores(Arc::new(FaultyScores(Arc::clone(&stores))))
        .build()
        .unwrap()
        .router();
    (router, stores)
}

/// The score records of `experiment` in `stores`.
async fn faulty_scores(stores: &Faulty, experiment: &Experiment) -> usize {
    let mut filter = ScoreFilter::default();
    filter.experiment_id = Some(experiment.id.clone());
    stores
        .scores
        .list_scores(&experiment.tenant_id, &filter, &PageRequest::default())
        .await
        .unwrap()
        .items
        .len()
}

/// Stores one scored result of a running experiment, and its score record, in `stores`.
async fn faulty_record(stores: &Faulty, experiment: &Experiment) {
    let mut result = ItemResult::new(
        experiment.id.clone(),
        item("dsi_a"),
        DatasetVersion::FIRST,
        ItemStatus::Completed,
    );
    result.scores = vec![ScoreResult::Scored(score(1.0))];
    stores
        .experiments
        .put_item_result(&experiment.tenant_id, &result)
        .await
        .unwrap();
    let target = ScoreTarget::ExperimentItem {
        experiment_id: experiment.id.clone(),
        item_id: item("dsi_a"),
        trace_id: None,
        run_id: None,
    };
    let record = ScoreRecord::new(
        experiment.tenant_id.clone(),
        target,
        ScoreSource::Experiment,
        score(1.0),
        None,
        Timestamp::now(),
    )
    .unwrap();
    stores
        .scores
        .put_scores(&experiment.tenant_id, &[record])
        .await
        .unwrap();
}

#[tokio::test]
async fn a_retried_delete_removes_the_scores_a_failed_one_left() {
    let (router, stores) = faulty();
    let experiment = seed(
        &stores.experiments,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    faulty_record(&stores, &experiment).await;
    stores.failed_score_deletes.store(1, Ordering::SeqCst);

    let uri = format!("/v1/experiments/{}", experiment.id);
    let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    // The experiment is gone, its scores are not yet.
    let (status, _) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(faulty_scores(&stores, &experiment).await, 1);

    let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert_eq!(faulty_scores(&stores, &experiment).await, 0);
}

#[tokio::test]
async fn a_retried_delete_takes_the_lease_a_failed_one_left() {
    let (router, stores) = faulty();
    let experiment = seed(
        &stores.experiments,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    stores.failed_deletes.store(1, Ordering::SeqCst);

    let uri = format!("/v1/experiments/{}", experiment.id);
    let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    // The first delete holds the lease now; the retry takes it again as its owner.
    let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, _) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_store_without_leases_or_a_vanished_experiment_does_not_block_a_delete() {
    for code in [ErrorCode::Unsupported, ErrorCode::NotFound] {
        let (router, stores) = faulty();
        let experiment = seed(
            &stores.experiments,
            &acme(),
            &dataset("ds_1"),
            ExperimentStatus::Running,
        )
        .await;
        *stores.claim_error.lock().unwrap() = Some(code);
        let uri = format!("/v1/experiments/{}", experiment.id);
        let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{code:?}: {body}");
        let (status, _) = call(&router, OWNER, Method::GET, &uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{code:?}");
    }
    // Any other claim error is the delete's error, and deletes nothing.
    let (router, stores) = faulty();
    let experiment = seed(
        &stores.experiments,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    *stores.claim_error.lock().unwrap() = Some(ErrorCode::Backend);
    let uri = format!("/v1/experiments/{}", experiment.id);
    let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    *stores.claim_error.lock().unwrap() = None;
    let (status, _) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn a_delete_does_not_claim_a_terminal_experiment() {
    let (router, stores) = faulty();
    let experiment = seed(
        &stores.experiments,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Completed,
    )
    .await;
    // A claim would fail: a terminal experiment is deleted without one.
    *stores.claim_error.lock().unwrap() = Some(ErrorCode::Backend);
    let uri = format!("/v1/experiments/{}", experiment.id);
    let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test]
async fn an_experiment_that_finishes_before_the_claim_is_deleted() {
    let (router, stores) = faulty();
    let experiment = seed(
        &stores.experiments,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    stores.finish_on_claim.store(true, Ordering::SeqCst);
    let uri = format!("/v1/experiments/{}", experiment.id);
    let (status, body) = call(&router, OWNER, Method::DELETE, &uri, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, _) = call(&router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// A server over `store` whose recovery ends experiments as soon as their lease lapses,
/// `batch` at a time.
fn recovering(store: &Arc<MemoryExperimentStore>, batch: u32) -> Server {
    Server::builder()
        .experiments(Arc::clone(store) as Arc<dyn ExperimentStore>)
        .recovery(RecoveryConfig::default().grace(Duration::ZERO).batch(batch))
        .build()
        .unwrap()
}

/// Claims `experiment` for a worker that then stops: its lease lapses at once.
async fn abandon(store: &MemoryExperimentStore, experiment: &Experiment) {
    store
        .claim_experiment(
            &experiment.tenant_id,
            &experiment.id,
            &WorkerId::generate(),
            ClaimTtl::MIN,
        )
        .await
        .unwrap();
}

async fn stored(store: &MemoryExperimentStore, experiment: &Experiment) -> Experiment {
    store
        .get_experiment(&experiment.tenant_id, &experiment.id)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn recovery_ends_the_experiments_whose_server_stopped() {
    let store = Arc::new(MemoryExperimentStore::new());
    let local = TenantId::local();
    let ds = dataset("ds_1");
    let abandoned = seed(&store, &local, &ds, ExperimentStatus::Running).await;
    abandon(&store, &abandoned).await;
    let cancelled = seed(&store, &acme(), &ds, ExperimentStatus::Running).await;
    abandon(&store, &cancelled).await;
    store.request_cancel(&acme(), &cancelled.id).await.unwrap();
    // Its server stopped between creating it and claiming it.
    let unclaimed = seed(&store, &local, &ds, ExperimentStatus::Pending).await;
    let live = seed(&store, &local, &ds, ExperimentStatus::Running).await;
    store
        .claim_experiment(&local, &live.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap();
    let done = seed(&store, &local, &ds, ExperimentStatus::Completed).await;
    // The memory store reads the wall clock: 20 ms is far past a 1 ms lease.
    tokio::time::sleep(Duration::from_millis(20)).await;

    let server = recovering(&store, 100);
    assert_eq!(server.recover_lapsed_experiments().await.unwrap(), 3);

    for failed in [&abandoned, &unclaimed] {
        let failed = stored(&store, failed).await;
        assert_eq!(failed.status, ExperimentStatus::Failed);
        let error = failed.error.unwrap();
        assert_eq!(error.code, ErrorCode::Timeout);
        assert_eq!(error.message, "server stopped");
        assert!(failed.finished_at.is_some());
    }
    let cancelled = stored(&store, &cancelled).await;
    assert_eq!(cancelled.status, ExperimentStatus::Cancelled);
    assert_eq!(cancelled.error, None);
    assert_eq!(
        stored(&store, &live).await.status,
        ExperimentStatus::Running
    );
    assert_eq!(stored(&store, &done).await, done);
    // Nothing is left for the next round.
    assert_eq!(server.recover_lapsed_experiments().await.unwrap(), 0);
}

#[tokio::test]
async fn recovery_pages_through_every_lapsed_experiment() {
    let store = Arc::new(MemoryExperimentStore::new());
    let mut experiments = Vec::new();
    for _ in 0..3 {
        let experiment = seed(
            &store,
            &TenantId::local(),
            &dataset("ds_1"),
            ExperimentStatus::Running,
        )
        .await;
        abandon(&store, &experiment).await;
        experiments.push(experiment);
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    let server = recovering(&store, 1);
    assert_eq!(server.recover_lapsed_experiments().await.unwrap(), 3);
    for experiment in &experiments {
        assert_eq!(
            stored(&store, experiment).await.status,
            ExperimentStatus::Failed
        );
    }
}

#[tokio::test]
async fn recovery_is_unsupported_without_experiments_or_leases() {
    let server = Server::builder().build().unwrap();
    let err = server.recover_lapsed_experiments().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);

    // `Faulty` does not forward `list_lapsed_experiments`: a store without leases.
    let server = Server::builder()
        .experiments(Arc::new(Faulty::default()))
        .build()
        .unwrap();
    let err = server.recover_lapsed_experiments().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
}

#[tokio::test]
async fn a_serving_server_recovers_experiments_at_boot() {
    let store = Arc::new(MemoryExperimentStore::new());
    let experiment = seed(
        &store,
        &TenantId::local(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    abandon(&store, &experiment).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let server = recovering(&store, 100);
    let serving = tokio::spawn(server.serve_with_shutdown("127.0.0.1:0", std::future::pending()));
    let mut status = ExperimentStatus::Running;
    for _ in 0..100 {
        status = stored(&store, &experiment).await.status;
        if status != ExperimentStatus::Running {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    serving.abort();
    assert_eq!(status, ExperimentStatus::Failed);
}

#[tokio::test]
async fn recovery_reads_experiments_in_pages_a_store_accepts() {
    let store = Arc::new(MemoryExperimentStore::new());
    let experiment = seed(
        &store,
        &TenantId::local(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    abandon(&store, &experiment).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    // A batch fit for runs but above what an experiment store lists at once.
    let server = recovering(&store, MAX_EXPERIMENT_BATCH + 1);
    assert_eq!(server.recover_lapsed_experiments().await.unwrap(), 1);
}

/// One server-sent event: its name, its id and its JSON data.
#[derive(Debug)]
struct Sent {
    event: String,
    id: Option<String>,
    data: Value,
}

/// Reads the event stream of `experiment` to its end, after `last_event_id` when given.
async fn events(
    router: &Router,
    experiment: &ExperimentId,
    last_event_id: Option<&str>,
) -> (StatusCode, Vec<Sent>) {
    let uri = format!("/v1/experiments/{experiment}/events");
    let mut request = request(OWNER, Method::GET, &uri, None);
    if let Some(last) = last_event_id {
        request
            .headers_mut()
            .insert("last-event-id", last.parse().unwrap());
    }
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    let sent = text
        .split("\n\n")
        .filter_map(|frame| {
            let field = |name: &str| {
                frame
                    .lines()
                    .find_map(|line| line.strip_prefix(name))
                    .map(|v| v.trim().to_owned())
            };
            Some(Sent {
                event: field("event:")?,
                id: field("id:"),
                data: serde_json::from_str(&field("data:")?).unwrap(),
            })
        })
        .collect();
    (status, sent)
}

/// The names, ids and item ids (for results) of `sent`.
fn outline(sent: &[Sent]) -> Vec<(String, Option<String>, Value)> {
    sent.iter()
        .map(|s| {
            assert_eq!(s.data["type"], json!(s.event), "{s:?}");
            (
                s.event.clone(),
                s.id.clone(),
                s.data["result"]["item_id"].clone(),
            )
        })
        .collect()
}

fn completed(seq: &str, item_id: &str) -> (String, Option<String>, Value) {
    (
        "item_completed".to_owned(),
        Some(seq.to_owned()),
        json!(item_id),
    )
}

fn ended() -> (String, Option<String>, Value) {
    ("experiment_finished".to_owned(), None, Value::Null)
}

#[tokio::test]
async fn the_event_stream_sends_stored_results_then_the_end() {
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
    record(&fixture, &experiment, "dsi_b", 0.0).await;
    complete(&fixture.store, &experiment).await;

    let (status, sent) = events(router, &experiment.id, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        outline(&sent),
        [completed("1", "dsi_a"), completed("2", "dsi_b"), ended()]
    );
    assert_eq!(sent[2].data["experiment"]["status"], "completed");

    // A reconnect starts after the last result it got.
    let (status, sent) = events(router, &experiment.id, Some("1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(outline(&sent), [completed("2", "dsi_b"), ended()]);
    let (_, sent) = events(router, &experiment.id, Some("2")).await;
    assert_eq!(outline(&sent), [ended()]);
}

#[tokio::test]
async fn the_event_stream_refuses_bad_requests() {
    let fixture = fixture();
    let router = &fixture.router;
    let experiment = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Completed,
    )
    .await;
    let unknown = ExperimentId::try_from("exp_unknown").unwrap();
    let uri = format!("/v1/experiments/{unknown}/events");
    let (status, body) = call(router, OWNER, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    // Another tenant's experiment is unknown too.
    let uri = format!("/v1/experiments/{}/events", experiment.id);
    let (status, _) = call(router, Some("globex:owner"), Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    for last in ["x", "-1"] {
        let (status, _) = events(router, &experiment.id, Some(last)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{last}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_live_event_stream_polls_for_new_results() {
    let fixture = fixture();
    let router = fixture.router.clone();
    let experiment = seed(
        &fixture.store,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let id = experiment.id.clone();
    let reading = tokio::spawn(async move { events(&router, &id, None).await });
    // Written while the stream waits: no server here runs the experiment, so only the
    // poll finds them.
    tokio::time::sleep(Duration::from_millis(500)).await;
    record(&fixture, &experiment, "dsi_a", 1.0).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    record(&fixture, &experiment, "dsi_b", 1.0).await;
    complete(&fixture.store, &experiment).await;

    let (status, sent) = reading.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        outline(&sent),
        [completed("1", "dsi_a"), completed("2", "dsi_b"), ended()]
    );
}

#[tokio::test]
async fn a_result_stored_just_before_the_end_is_sent() {
    let (router, stores) = faulty();
    let experiment = seed(
        &stores.experiments,
        &acme(),
        &dataset("ds_1"),
        ExperimentStatus::Running,
    )
    .await;
    let last = ItemResult::new(
        experiment.id.clone(),
        item("dsi_last"),
        DatasetVersion::FIRST,
        ItemStatus::Completed,
    );
    // The route reads the experiment, `running`; the stream's first round reads it
    // `running` too, then the result and the final status land before it reads results.
    *stores.finish_after_read.lock().unwrap() = Some((1, last));
    let (status, sent) = events(&router, &experiment.id, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(outline(&sent), [completed("1", "dsi_last"), ended()]);
}
