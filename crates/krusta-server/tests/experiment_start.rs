//! Starting experiments on the server (RFC 0017, "Starting an experiment on the
//! server"): `POST /v1/experiments` runs an agent or a scorer over a dataset version in
//! the server process, with the scorers registered on the server.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header};
use futures_util::FutureExt;
use futures_util::stream::{self, BoxStream, StreamExt};
use http_body_util::BodyExt;
use krusta_core::Result;
use krusta_core::connector::{DatasetStore, ExperimentStore, RunStore, ScoreStore, Store};
use krusta_core::event::RunEvent;
use krusta_core::experiment::ExperimentStatus;
use krusta_core::feedback::ScoreFilter;
use krusta_core::id::{AgentId, ExperimentId, RunId, TenantId, UserId};
use krusta_core::memory::{
    MemoryDatasetStore, MemoryExperimentStore, MemoryScoreStore, MemoryStore,
};
use krusta_core::message::{Message, Role};
use krusta_core::page::PageRequest;
use krusta_core::principal::{Caller, Principal, ProjectRole};
use krusta_core::run::{RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::scope::Scope;
use krusta_core::tool::ToolSpec;
use krusta_evals::checks;
use krusta_server::{Authenticator, Server, TenancyMode};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tower::ServiceExt;

/// Answers with the text of the user's last message; with a gate, waits for it first.
struct Echo {
    id: AgentId,
    gate: Option<Arc<Notify>>,
}

#[async_trait::async_trait]
impl AgentRunner for Echo {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn description(&self) -> Option<&str> {
        None
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        let text = input
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::User)
            .map(Message::text)
            .unwrap_or_default();
        let gate = self.gate.clone();
        let events = stream::once(async move {
            if let Some(gate) = gate {
                gate.notified().await;
            }
            stream::iter(vec![
                RunEvent::RunStarted,
                RunEvent::Message {
                    message: Message::assistant(text),
                },
                RunEvent::RunFinished {
                    status: RunStatus::Completed,
                    usage: Usage::default(),
                    error: None,
                },
            ])
        })
        .flatten();
        Ok(events.boxed())
    }

    async fn resume(
        &self,
        run_id: &RunId,
        _payload: Value,
        _context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        Err(krusta_core::Error::not_found("suspended run", run_id))
    }
}

struct Fixture {
    router: Router,
    store: Arc<MemoryStore>,
    experiments: Arc<MemoryExperimentStore>,
    scores: Arc<MemoryScoreStore>,
}

/// Reads the tenant from the token, `<tenant>:<role>` with `owner` or `member`.
struct TenantAuth;

#[async_trait::async_trait]
impl Authenticator for TenantAuth {
    async fn authenticate(&self, headers: &HeaderMap) -> Result<RequestContext> {
        let (tenant, role) = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .and_then(|v| v.split_once(':'))
            .ok_or_else(|| krusta_core::Error::unauthorized("unknown token"))?;
        let role = match role {
            "owner" => ProjectRole::Owner,
            "member" => ProjectRole::Member,
            _ => return Err(krusta_core::Error::unauthorized("unknown role")),
        };
        let ana = Principal::User {
            user_id: UserId::from_static("ana"),
        };
        let caller = Caller::new(Some(ana), Scope::tenant(tenant.try_into()?));
        Ok(RequestContext::new(caller.with_roles(vec![role])))
    }
}

/// How many experiments the fixture's server runs at once, and whether it serves
/// several tenants (read from the token by [`TenantAuth`]).
#[derive(Clone, Copy)]
struct Limits {
    per_tenant: usize,
    total: usize,
    tenants: bool,
}

/// A server with agent `echo` (held at `gate` when given), the memory stores and the
/// `equals_expected` scorer, running at most `max` experiments per tenant.
fn fixture(gate: Option<Arc<Notify>>, max: usize) -> Fixture {
    fixture_with(
        gate,
        Limits {
            per_tenant: max,
            total: 16,
            tenants: false,
        },
    )
}

/// [`fixture`] with the given limits and tenancy.
fn fixture_with(gate: Option<Arc<Notify>>, limits: Limits) -> Fixture {
    let store = Arc::new(MemoryStore::default());
    let experiments = Arc::new(MemoryExperimentStore::new());
    let scores = Arc::new(MemoryScoreStore::new());
    let echo = Echo {
        id: AgentId::try_from("echo").unwrap(),
        gate,
    };
    let mut builder = Server::builder();
    if limits.tenants {
        builder = builder
            .auth(Arc::new(TenantAuth))
            .tenancy(TenancyMode::Multi);
    }
    let router = builder
        .agent(Arc::new(echo))
        .store(Arc::clone(&store) as Arc<dyn Store>)
        .datasets(Arc::new(MemoryDatasetStore::default()) as Arc<dyn DatasetStore>)
        .experiments(Arc::clone(&experiments) as Arc<dyn ExperimentStore>)
        .scores(Arc::clone(&scores) as Arc<dyn ScoreStore>)
        .scorer(Arc::new(checks::equals_expected()))
        .max_experiments_per_tenant(limits.per_tenant)
        .max_experiments(limits.total)
        .build()
        .unwrap()
        .router();
    Fixture {
        router,
        store,
        experiments,
        scores,
    }
}

async fn call(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    call_as(router, None, method, uri, body).await
}

/// [`call`] with the bearer `token`, when given.
async fn call_as(
    router: &Router,
    token: Option<&str>,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let request = match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

/// Creates a dataset with two items, `hi` (expects `hi`) and `bye` (expects `ciao`),
/// and returns its id.
async fn dataset(router: &Router) -> String {
    dataset_as(router, None).await
}

/// [`dataset`] as the caller of `token`.
async fn dataset_as(router: &Router, token: Option<&str>) -> String {
    let (status, body) = call_as(
        router,
        token,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": "faq"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    let items = json!({"upsert": [
        {"input": "hi", "ground_truth": "hi"},
        {"input": "bye", "ground_truth": "ciao"},
    ]});
    let uri = format!("/v1/datasets/{id}/items");
    let (status, body) = call_as(router, token, Method::POST, &uri, Some(items)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    id
}

fn agent_request(dataset_id: &str) -> Value {
    json!({
        "name": "echo on faq",
        "dataset_id": dataset_id,
        "target": {"type": "agent", "agent_id": "echo"},
        "scorers": ["equals_expected"],
        // `echo` calls no tool and serves no mocks.
        "config": {"unmocked_tool_policy": "allow"},
    })
}

/// Waits until the experiment `id` (local tenant) is terminal, for at most 2 seconds,
/// and returns its status (still `running` when it did not finish).
async fn finished(store: &MemoryExperimentStore, id: &str) -> ExperimentStatus {
    finished_in(store, &TenantId::local(), id).await
}

/// [`finished`] for an experiment of `tenant`.
async fn finished_in(
    store: &MemoryExperimentStore,
    tenant: &TenantId,
    id: &str,
) -> ExperimentStatus {
    let id = ExperimentId::try_from(id).unwrap();
    let mut status = ExperimentStatus::Running;
    for _ in 0..200 {
        status = store
            .get_experiment(tenant, &id)
            .await
            .unwrap()
            .unwrap()
            .status;
        if status.is_terminal() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    status
}

#[tokio::test]
async fn an_agent_experiment_runs_on_the_server() {
    let fixture = fixture(None, 4);
    let router = &fixture.router;
    let dataset_id = dataset(router).await;

    let (status, body) = call(
        router,
        Method::POST,
        "/v1/experiments",
        Some(agent_request(&dataset_id)),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["name"], "echo on faq");
    // The dataset's latest version.
    assert_eq!(body["dataset_version"], 1);
    assert_ne!(body["status"], "pending");
    let id = body["id"].as_str().unwrap();

    assert_eq!(
        finished(&fixture.experiments, id).await,
        ExperimentStatus::Completed
    );
    let uri = format!("/v1/experiments/{id}/items");
    let (status, body) = call(router, Method::GET, &uri, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let results = body["items"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    // `hi` echoes its expected answer, `bye` does not.
    let mut values: Vec<f64> = results
        .iter()
        .map(|r| r["scores"][0]["value"].as_f64().unwrap())
        .collect();
    values.sort_by(f64::total_cmp);
    assert_eq!(values, [0.0, 1.0]);

    // Each item ran as a stored run of the experiment, in the caller's tenant.
    let run_id = RunId::try_from(results[0]["run_id"].as_str().unwrap()).unwrap();
    let run = fixture
        .store
        .get_run(&TenantId::local(), &run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.experiment.unwrap().experiment_id.as_str(), id);
    // And the scores went to the score store.
    let mut filter = ScoreFilter::default();
    filter.experiment_id = Some(ExperimentId::try_from(id).unwrap());
    let scores = fixture
        .scores
        .list_scores(&TenantId::local(), &filter, &PageRequest::default())
        .await
        .unwrap();
    assert_eq!(scores.items.len(), 2);
}

#[tokio::test]
async fn a_scorer_experiment_calibrates_a_registered_scorer() {
    let fixture = fixture(None, 4);
    let router = &fixture.router;
    let (_, body) = call(
        router,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": "grades"})),
    )
    .await;
    let dataset_id = body["id"].as_str().unwrap().to_owned();
    let input = json!({
        "turns": [{"input": [{"role": "user", "content": [{"type": "text", "text": "hi"}]}],
                   "output": [{"role": "assistant", "content": [{"type": "text", "text": "hi"}]}]}],
        "expected": "hi",
    });
    let items = json!({"upsert": [{"input": input, "ground_truth": {"type": "scored"}}]});
    let uri = format!("/v1/datasets/{dataset_id}/items");
    let (status, body) = call(router, Method::POST, &uri, Some(items)).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let request = json!({
        "name": "calibrate equals_expected",
        "dataset_id": dataset_id,
        "target": {"type": "scorer", "scorer": "equals_expected"},
        "scorers": ["equals_expected"],
    });
    let (status, body) = call(router, Method::POST, "/v1/experiments", Some(request)).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["target"]["type"], "scorer");
    let id = body["id"].as_str().unwrap();
    assert_eq!(
        finished(&fixture.experiments, id).await,
        ExperimentStatus::Completed
    );
}

#[tokio::test]
async fn invalid_starts_are_refused_and_store_nothing() {
    let fixture = fixture(None, 4);
    let router = &fixture.router;
    let dataset_id = dataset(router).await;
    let (_, empty) = call(
        router,
        Method::POST,
        "/v1/datasets",
        Some(json!({"name": "empty"})),
    )
    .await;
    let empty = empty["id"].as_str().unwrap();

    let with = |change: &dyn Fn(&mut Value)| {
        let mut request = agent_request(&dataset_id);
        change(&mut request);
        request
    };
    let cases = [
        (
            with(&|r| r["target"]["agent_id"] = json!("nobody")),
            "invalid_input",
        ),
        (
            with(&|r| r["target"]["version"] = json!("v1")),
            "invalid_input",
        ),
        (with(&|r| r["scorers"] = json!(["nobody"])), "invalid_input"),
        (with(&|r| r["scorers"] = json!([])), "invalid_input"),
        (with(&|r| r["name"] = json!("")), "invalid_input"),
        (with(&|r| r["dataset_version"] = json!(9)), "invalid_input"),
        (
            with(&|r| r["dataset_id"] = json!("ds_missing")),
            "not_found",
        ),
        (with(&|r| r["dataset_id"] = json!(empty)), "invalid_input"),
        (
            with(&|r| r["target"] = json!({"type": "custom", "name": "mine"})),
            "unsupported",
        ),
        (
            with(&|r| r["target"] = json!({"type": "workflow", "workflow_id": "w"})),
            "unsupported",
        ),
    ];
    for (request, code) in cases {
        let status = match code {
            "not_found" => StatusCode::NOT_FOUND,
            "unsupported" => StatusCode::NOT_IMPLEMENTED,
            _ => StatusCode::BAD_REQUEST,
        };
        let (answer, body) = call(
            router,
            Method::POST,
            "/v1/experiments",
            Some(request.clone()),
        )
        .await;
        assert_eq!(answer, status, "{request}: {body}");
        assert_eq!(body["error"]["code"], code, "{request}");
    }
    let listed = fixture
        .experiments
        .list_experiments(&TenantId::local(), None, &PageRequest::default())
        .await
        .unwrap();
    assert_eq!(listed.items, []);
}

#[tokio::test]
async fn a_tenant_runs_a_bounded_number_of_experiments() {
    let gate = Arc::new(Notify::new());
    let fixture = fixture(Some(Arc::clone(&gate)), 1);
    let router = &fixture.router;
    let dataset_id = dataset(router).await;

    let (status, body) = call(
        router,
        Method::POST,
        "/v1/experiments",
        Some(agent_request(&dataset_id)),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let first = body["id"].as_str().unwrap().to_owned();
    let (status, body) = call(
        router,
        Method::POST,
        "/v1/experiments",
        Some(agent_request(&dataset_id)),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "rate_limited");

    // Once the first ends, its slot is free again.
    gate.notify_waiters();
    let release = tokio::spawn({
        let gate = Arc::clone(&gate);
        async move {
            loop {
                gate.notify_waiters();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    });
    assert_eq!(
        finished(&fixture.experiments, &first).await,
        ExperimentStatus::Completed
    );
    let mut answer = StatusCode::TOO_MANY_REQUESTS;
    for _ in 0..100 {
        (answer, _) = call(
            router,
            Method::POST,
            "/v1/experiments",
            Some(agent_request(&dataset_id)),
        )
        .await;
        if answer != StatusCode::TOO_MANY_REQUESTS {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    release.abort();
    assert_eq!(answer, StatusCode::CREATED);
}

#[tokio::test]
async fn a_server_without_the_stores_cannot_start_experiments() {
    let router = Server::builder()
        .experiments(Arc::new(MemoryExperimentStore::new()))
        .build()
        .unwrap()
        .router();
    let (status, body) = call(
        &router,
        Method::POST,
        "/v1/experiments",
        Some(agent_request("ds_1")),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["error"]["code"], "unsupported");
}

#[tokio::test]
async fn any_caller_lists_the_registered_scorers() {
    let fixture = fixture_with(
        None,
        Limits {
            per_tenant: 4,
            total: 16,
            tenants: true,
        },
    );
    for token in [ACME, Some("acme:member")] {
        let (status, body) =
            call_as(&fixture.router, token, Method::GET, "/v1/scorers", None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["items"],
            json!([{
                "name": "equals_expected",
                "direction": "higher_is_better",
                "kind": "code",
                "description": "The answer equals the expected answer.",
            }])
        );
    }
    let (status, _) = call_as(&fixture.router, None, Method::GET, "/v1/scorers", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let router = Server::builder().build().unwrap().router();
    let (status, body) = call(&router, Method::GET, "/v1/scorers", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["items"], json!([]));
}

#[test]
fn scorer_names_and_the_experiment_limit_are_checked_when_built() {
    let err = Server::builder()
        .scorer(Arc::new(checks::equals_expected()))
        .scorer(Arc::new(checks::equals_expected()))
        .build()
        .unwrap_err();
    assert_eq!(err.code(), krusta_core::ErrorCode::Conflict);
    let err = Server::builder()
        .max_experiments_per_tenant(0)
        .build()
        .unwrap_err();
    assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
    let err = Server::builder().max_experiments(0).build().unwrap_err();
    assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
}

const ACME: Option<&str> = Some("acme:owner");
const GLOBEX: Option<&str> = Some("globex:owner");

fn tenant(name: &str) -> TenantId {
    TenantId::try_from(name).unwrap()
}

/// Starts an experiment as `token` and answers its status and body.
async fn start_as(router: &Router, token: Option<&str>, dataset_id: &str) -> (StatusCode, Value) {
    call_as(
        router,
        token,
        Method::POST,
        "/v1/experiments",
        Some(agent_request(dataset_id)),
    )
    .await
}

#[tokio::test]
async fn an_experiment_runs_in_the_callers_tenant_only() {
    let fixture = fixture_with(
        None,
        Limits {
            per_tenant: 4,
            total: 16,
            tenants: true,
        },
    );
    let router = &fixture.router;
    let dataset_id = dataset_as(router, ACME).await;

    // Another tenant cannot run acme's dataset, and learns nothing about it.
    let (status, body) = start_as(router, GLOBEX, &dataset_id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["code"], "not_found");
    let mut with_version = agent_request(&dataset_id);
    with_version["dataset_version"] = json!(1);
    let (status, body) = call_as(
        router,
        GLOBEX,
        Method::POST,
        "/v1/experiments",
        Some(with_version),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, body) = start_as(router, ACME, &dataset_id).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap();
    assert_eq!(
        finished_in(&fixture.experiments, &tenant("acme"), id).await,
        ExperimentStatus::Completed
    );
    // Its runs and scores are acme's, and globex sees none of them.
    let experiment_id = ExperimentId::try_from(id).unwrap();
    let mut filter = ScoreFilter::default();
    filter.experiment_id = Some(experiment_id.clone());
    for (name, expected) in [("acme", 2), ("globex", 0)] {
        let scores = fixture
            .scores
            .list_scores(&tenant(name), &filter, &PageRequest::default())
            .await
            .unwrap();
        assert_eq!(scores.items.len(), expected, "{name}");
    }
    let results = fixture
        .experiments
        .list_item_results(&tenant("acme"), &experiment_id, &PageRequest::default())
        .await
        .unwrap();
    for result in &results.items {
        let run_id = result.run_id.as_ref().unwrap();
        assert!(
            fixture
                .store
                .get_run(&tenant("acme"), run_id)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            fixture
                .store
                .get_run(&tenant("globex"), run_id)
                .await
                .unwrap()
                .is_none()
        );
    }
    let (status, body) = call_as(router, GLOBEX, Method::GET, "/v1/experiments", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["items"], json!([]));
}

#[tokio::test]
async fn members_may_not_start_experiments() {
    let fixture = fixture_with(
        None,
        Limits {
            per_tenant: 4,
            total: 16,
            tenants: true,
        },
    );
    let router = &fixture.router;
    let dataset_id = dataset_as(router, ACME).await;
    // Refused before the body is read, even a malformed one.
    for body in [agent_request(&dataset_id), json!([1])] {
        let (status, answer) = call_as(
            router,
            Some("acme:member"),
            Method::POST,
            "/v1/experiments",
            Some(body),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{answer}");
        assert_eq!(answer["error"]["code"], "policy_denied");
    }
}

#[tokio::test]
async fn the_limits_are_per_tenant_and_per_server() {
    let gate = Arc::new(Notify::new());
    let fixture = fixture_with(
        Some(Arc::clone(&gate)),
        Limits {
            per_tenant: 1,
            total: 2,
            tenants: true,
        },
    );
    let router = &fixture.router;
    let acme = dataset_as(router, ACME).await;
    let globex = dataset_as(router, GLOBEX).await;
    let initech = dataset_as(router, Some("initech:owner")).await;

    let (status, body) = start_as(router, ACME, &acme).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    // Acme is at its limit; globex is not held back by it.
    let (status, body) = start_as(router, ACME, &acme).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    let (status, body) = start_as(router, GLOBEX, &globex).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    // The server is at its limit: a third tenant waits too.
    let (status, body) = start_as(router, Some("initech:owner"), &initech).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert_eq!(body["error"]["code"], "rate_limited");
}

#[tokio::test]
async fn a_dropped_request_neither_cancels_the_run_nor_keeps_its_slot() {
    let fixture = fixture(None, 1);
    let router = &fixture.router;
    let dataset_id = dataset(router).await;

    // Polled once: the run is spawned, then the request is dropped before it answers.
    // This relies on nothing on the path yielding before the spawn (the memory stores
    // and the middleware are ready at once); if that changes, no experiment appears
    // below.
    let dropped = call(
        router,
        Method::POST,
        "/v1/experiments",
        Some(agent_request(&dataset_id)),
    )
    .now_or_never();
    assert!(
        dropped.is_none(),
        "the request answered before it was dropped: {dropped:?}"
    );

    // The run goes on to the end.
    let mut listed = Vec::new();
    for _ in 0..200 {
        listed = fixture
            .experiments
            .list_experiments(&TenantId::local(), None, &PageRequest::default())
            .await
            .unwrap()
            .items;
        if !listed.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let [experiment] = listed.as_slice() else {
        unreachable!("one experiment, not {listed:?}");
    };
    assert_eq!(
        finished(&fixture.experiments, experiment.id.as_str()).await,
        ExperimentStatus::Completed
    );
    // And its slot is free again.
    let mut answer = StatusCode::TOO_MANY_REQUESTS;
    for _ in 0..100 {
        (answer, _) = call(
            router,
            Method::POST,
            "/v1/experiments",
            Some(agent_request(&dataset_id)),
        )
        .await;
        if answer != StatusCode::TOO_MANY_REQUESTS {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(answer, StatusCode::CREATED);
}

#[tokio::test]
async fn a_body_over_the_limit_is_refused_before_it_is_parsed() {
    let fixture = fixture(None, 1);
    let router = &fixture.router;
    let mut request = agent_request("ds_1");
    request["metadata"] = json!({"pad": "x".repeat(600 * 1024)});
    let (status, body) = call(router, Method::POST, "/v1/experiments", Some(request)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let message = body["error"]["message"].as_str().unwrap();
    assert!(message.contains("length limit"), "{message}");
}

#[tokio::test(start_paused = true)]
async fn the_server_running_an_experiment_wakes_its_event_streams() {
    let gate = Arc::new(Notify::new());
    let fixture = fixture(Some(Arc::clone(&gate)), 4);
    let router = &fixture.router;
    let dataset_id = dataset(router).await;
    let (status, body) = call(
        router,
        Method::POST,
        "/v1/experiments",
        Some(agent_request(&dataset_id)),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();

    // Forwards the stream's text as it comes.
    let (frames, mut received) = tokio::sync::mpsc::unbounded_channel();
    let request = Request::builder()
        .uri(format!("/v1/experiments/{id}/events"))
        .body(Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let reading = tokio::spawn(async move {
        let mut body = response.into_body();
        while let Some(frame) = body.frame().await {
            if let Ok(data) = frame.unwrap().into_data() {
                let _ = frames.send(String::from_utf8(data.to_vec()).unwrap());
            }
        }
    });
    // Waits (in paused time) until the stream sent `wanted`, and returns how long it took.
    let mut text = String::new();
    let mut wait_for = async |wanted: &str| {
        let since = tokio::time::Instant::now();
        while !text.contains(wanted) {
            let more = tokio::time::timeout(Duration::from_secs(30), received.recv())
                .await
                .unwrap()
                .unwrap();
            text.push_str(&more);
        }
        since.elapsed()
    };

    // One item ends while the other is held: the stored result wakes the stream at once,
    // not at its next poll, 2 s later.
    tokio::time::sleep(Duration::from_millis(10)).await;
    gate.notify_one();
    let waited = wait_for("event: item_completed").await;
    assert!(waited < Duration::from_secs(1), "{waited:?}");
    gate.notify_one();
    let waited = wait_for("event: experiment_finished").await;
    assert!(waited < Duration::from_secs(1), "{waited:?}");
    reading.await.unwrap();
    assert_eq!(text.matches("event: item_completed").count(), 2, "{text}");
}
