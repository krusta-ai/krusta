//! `GET /v1/scorers` and the scorers of agents' online scorers (RFC 0017, online scoring
//! rule 5).

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use futures_util::stream::BoxStream;
use http_body_util::BodyExt;
use krusta_core::event::RunEvent;
use krusta_core::id::AgentId;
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
}
