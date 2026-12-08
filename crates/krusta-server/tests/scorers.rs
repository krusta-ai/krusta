//! `GET /v1/scorers` and the scorers of agents' online scorers (RFC 0017, online scoring
//! rule 5): listed, checked for conflicts and usable by experiments.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use futures_util::stream::BoxStream;
use http_body_util::BodyExt;
use krusta_core::connector::{DatasetStore, ExperimentStore, ScoreStore, Store};
use krusta_core::event::RunEvent;
use krusta_core::id::AgentId;
use krusta_core::memory::{
    MemoryDatasetStore, MemoryExperimentStore, MemoryScoreStore, MemoryStore,
};
use krusta_core::online::OnlineScorer;
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_core::score::Scorer;
use krusta_core::tool::ToolSpec;
use krusta_core::trace::SampleRatio;
use krusta_core::{Error, ErrorCode, Result, async_trait};
use krusta_evals::checks;
use krusta_server::Server;
use serde_json::{Value, json};
use tower::ServiceExt;

/// An agent that only declares online scorers; it never runs.
struct Graded {
    id: AgentId,
    online: Vec<OnlineScorer>,
}

#[async_trait]
impl AgentRunner for Graded {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    fn online_scorers(&self) -> &[OnlineScorer] {
        &self.online
    }

    async fn start(&self, _input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        Err(Error::unsupported("this agent never runs"))
    }
}

fn agent(id: &str, scorers: &[&Arc<dyn Scorer>]) -> Arc<dyn AgentRunner> {
    let online = scorers
        .iter()
        .map(|scorer| OnlineScorer::new(Arc::clone(scorer), SampleRatio::try_from(0.5).unwrap()))
        .collect();
    Arc::new(Graded {
        id: AgentId::try_from(id).unwrap(),
        online,
    })
}

async fn names(router: Router) -> Value {
    let request = Request::builder()
        .method(Method::GET)
        .uri("/v1/scorers")
        .body(Body::empty())
        .unwrap();
    let response = router.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    body["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["name"].clone())
        .collect()
}

#[tokio::test]
async fn agents_online_scorers_are_listed_once_by_name() {
    let exact: Arc<dyn Scorer> = Arc::new(checks::equals_expected());
    let polite: Arc<dyn Scorer> = Arc::new(checks::includes("please"));
    let router = Server::builder()
        .scorer(Arc::clone(&polite))
        // The same scorer, registered and attached to two agents: listed once.
        .agent(agent("support", &[&exact, &polite]))
        .agent(agent("billing", &[&exact]))
        .build()
        .unwrap()
        .router();
    let mut expected = [
        checks::equals_expected().info().name.to_string(),
        checks::includes("please").info().name.to_string(),
    ];
    expected.sort();
    assert_eq!(names(router).await, json!(expected), "by name");
}

#[test]
fn another_scorer_under_a_taken_name_is_a_conflict() {
    let one: Arc<dyn Scorer> = Arc::new(checks::equals_expected());
    let other: Arc<dyn Scorer> = Arc::new(checks::equals_expected());
    let err = Server::builder()
        .scorer(one)
        .agent(agent("support", &[&other]))
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    assert!(err.message().contains("support"), "{err}");

    // Two agents, each with its own scorer under one name.
    let another: Arc<dyn Scorer> = Arc::new(checks::equals_expected());
    let err = Server::builder()
        .agent(agent("support", &[&other]))
        .agent(agent("billing", &[&another]))
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    // Agents are registered in id order, so `support` finds the name taken by `billing`.
    assert!(err.message().contains("`support`"), "{err}");
}

/// Sends `body` to `uri` with `method` and returns the status and the JSON answer.
async fn call(router: &Router, method: Method, uri: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn an_experiment_uses_an_online_scorer_by_name() {
    let exact: Arc<dyn Scorer> = Arc::new(checks::equals_expected());
    // `equals_expected` is attached to an agent only, never registered on the server.
    let router = Server::builder()
        .agent(agent("support", &[&exact]))
        .store(Arc::new(MemoryStore::default()) as Arc<dyn Store>)
        .datasets(Arc::new(MemoryDatasetStore::default()) as Arc<dyn DatasetStore>)
        .experiments(Arc::new(MemoryExperimentStore::new()) as Arc<dyn ExperimentStore>)
        .scores(Arc::new(MemoryScoreStore::new()) as Arc<dyn ScoreStore>)
        .build()
        .unwrap()
        .router();
    let (status, body) = call(
        &router,
        Method::POST,
        "/v1/datasets",
        json!({"name": "grades"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let dataset_id = body["id"].as_str().unwrap().to_owned();
    let input = json!({
        "turns": [{"input": [{"role": "user", "content": [{"type": "text", "text": "hi"}]}],
                   "output": [{"role": "assistant", "content": [{"type": "text", "text": "hi"}]}]}],
        "expected": "hi",
    });
    let items = json!({"upsert": [{"input": input, "ground_truth": {"type": "scored"}}]});
    let uri = format!("/v1/datasets/{dataset_id}/items");
    let (status, body) = call(&router, Method::POST, &uri, items).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let request = json!({
        "name": "calibrate equals_expected",
        "dataset_id": dataset_id,
        "target": {"type": "scorer", "scorer": "equals_expected"},
        "scorers": ["equals_expected"],
    });
    let (status, body) = call(&router, Method::POST, "/v1/experiments", request).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
