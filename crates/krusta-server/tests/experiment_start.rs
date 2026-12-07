//! Starting experiments on the server (RFC 0017, "Starting an experiment on the
//! server"): `POST /v1/experiments` runs an agent or a scorer over a dataset version in
//! the server process, with the scorers registered on the server.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use futures_util::stream::{self, BoxStream, StreamExt};
use http_body_util::BodyExt;
use krusta_core::Result;
use krusta_core::connector::{DatasetStore, ExperimentStore, RunStore, ScoreStore, Store};
use krusta_core::event::RunEvent;
use krusta_core::experiment::ExperimentStatus;
use krusta_core::feedback::ScoreFilter;
use krusta_core::id::{AgentId, ExperimentId, RunId, TenantId};
use krusta_core::memory::{
    MemoryDatasetStore, MemoryExperimentStore, MemoryScoreStore, MemoryStore,
};
use krusta_core::message::{Message, Role};
use krusta_core::page::PageRequest;
use krusta_core::run::{RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_evals::checks;
use krusta_server::Server;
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

/// A server with agent `echo` (held at `gate` when given), the memory stores and the
/// `equals_expected` scorer, running at most `max` experiments per tenant.
fn fixture(gate: Option<Arc<Notify>>, max: usize) -> Fixture {
    let store = Arc::new(MemoryStore::default());
    let experiments = Arc::new(MemoryExperimentStore::new());
    let scores = Arc::new(MemoryScoreStore::new());
    let echo = Echo {
        id: AgentId::try_from("echo").unwrap(),
        gate,
    };
    let router = Server::builder()
        .agent(Arc::new(echo))
        .store(Arc::clone(&store) as Arc<dyn Store>)
        .datasets(Arc::new(MemoryDatasetStore::default()) as Arc<dyn DatasetStore>)
        .experiments(Arc::clone(&experiments) as Arc<dyn ExperimentStore>)
        .scores(Arc::clone(&scores) as Arc<dyn ScoreStore>)
        .scorer(Arc::new(checks::equals_expected()))
        .max_experiments_per_tenant(max)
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
    let builder = Request::builder().method(method).uri(uri);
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
    let (status, body) = call(
        router,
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
    let (status, body) = call(router, Method::POST, &uri, Some(items)).await;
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
    let id = ExperimentId::try_from(id).unwrap();
    let mut status = ExperimentStatus::Running;
    for _ in 0..200 {
        status = store
            .get_experiment(&TenantId::local(), &id)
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
            StatusCode::BAD_REQUEST,
            "invalid_input",
        ),
        (
            with(&|r| r["scorers"] = json!(["nobody"])),
            StatusCode::BAD_REQUEST,
            "invalid_input",
        ),
        (
            with(&|r| r["scorers"] = json!([])),
            StatusCode::BAD_REQUEST,
            "invalid_input",
        ),
        (
            with(&|r| r["name"] = json!("")),
            StatusCode::BAD_REQUEST,
            "invalid_input",
        ),
        (
            with(&|r| r["dataset_version"] = json!(9)),
            StatusCode::BAD_REQUEST,
            "invalid_input",
        ),
        (
            with(&|r| r["dataset_id"] = json!("ds_missing")),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            with(&|r| r["dataset_id"] = json!(empty)),
            StatusCode::BAD_REQUEST,
            "invalid_input",
        ),
        (
            with(&|r| r["target"] = json!({"type": "custom", "name": "mine"})),
            StatusCode::NOT_IMPLEMENTED,
            "unsupported",
        ),
        (
            with(&|r| r["target"] = json!({"type": "workflow", "workflow_id": "w"})),
            StatusCode::NOT_IMPLEMENTED,
            "unsupported",
        ),
    ];
    for (request, status, code) in cases {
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
}
