//! The experiment calls of the client against a real `krusta_server::Server` (RFC 0017):
//! starting experiments, reading and comparing them, and following their results.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{self, BoxStream, StreamExt};
use krusta_client::{Client, ReconnectPolicy};
use krusta_core::connector::Store;
use krusta_core::dataset::DatasetVersion;
use krusta_core::dataset::{ItemWrite, NewDataset, NewItem, UnmockedToolPolicy};
use krusta_core::event::RunEvent;
use krusta_core::experiment::{
    CompareExperimentsRequest, CreateExperimentRequest, Experiment, ExperimentEvent,
    ExperimentStatus, ExperimentTarget, ItemResult, ItemStatus,
};
use krusta_core::id::{
    AgentId, DatasetId, DatasetItemId, DatasetName, ExperimentId, RunId, ScorerName, TenantId,
};
use krusta_core::memory::{
    MemoryDatasetStore, MemoryExperimentStore, MemoryScoreStore, MemoryStore,
};
use krusta_core::message::{Message, Role};
use krusta_core::page::PageRequest;
use krusta_core::run::{RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::{ErrorCode, Result};
use krusta_server::axum::http::HeaderMap;
use krusta_server::axum::http::StatusCode;
use krusta_server::axum::response::IntoResponse;
use krusta_server::axum::response::sse::{Event, Sse};
use krusta_server::axum::routing::get;
use krusta_server::{Server, SimpleAuth, axum};
use serde_json::{Value, json};

/// Answers with the text of the user's last message.
struct Echo(AgentId);

#[async_trait::async_trait]
impl AgentRunner for Echo {
    fn id(&self) -> &AgentId {
        &self.0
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
        Ok(stream::iter(vec![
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
        .boxed())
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

/// A server with agent `echo`, scorer `equals_expected` and the memory stores, with or
/// without authentication, and its client. Without it every caller may use experiments;
/// `SimpleAuth` callers have no role.
async fn start(auth: bool) -> Client {
    let mut builder = Server::builder()
        .agent(Arc::new(Echo(AgentId::try_from("echo").unwrap())))
        .store(Arc::new(MemoryStore::default()) as Arc<dyn Store>)
        .datasets(Arc::new(MemoryDatasetStore::default()))
        .experiments(Arc::new(MemoryExperimentStore::new()))
        .scores(Arc::new(MemoryScoreStore::new()))
        .scorer(Arc::new(krusta_evals::checks::equals_expected()));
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

fn page() -> PageRequest {
    PageRequest {
        limit: 50,
        cursor: None,
    }
}

/// A dataset of `hi` (expects `hi`) and `bye` (expects `ciao`).
async fn dataset(client: &Client) -> DatasetId {
    let name = DatasetName::try_from("faq").unwrap();
    let dataset = client.create_dataset(&NewDataset::new(name)).await.unwrap();
    // `echo` calls no tool and serves no mocks.
    let item = |input: &str, expected: &str| {
        NewItem::new(json!(input))
            .with_ground_truth(json!(expected))
            .with_unmocked_tool_policy(UnmockedToolPolicy::Allow)
    };
    let write = ItemWrite::default().with_upsert(vec![item("hi", "hi"), item("bye", "ciao")]);
    client
        .write_dataset_items(&dataset.id, write)
        .await
        .unwrap();
    dataset.id
}

fn request(dataset_id: &DatasetId) -> CreateExperimentRequest {
    CreateExperimentRequest::new(
        "echo on faq",
        dataset_id.clone(),
        ExperimentTarget::agent(AgentId::try_from("echo").unwrap()),
        vec![ScorerName::from_static("equals_expected")],
    )
}

/// Every event of the experiment's stream after `after`, to its end.
async fn follow(client: &Client, id: &ExperimentId, after: Option<u64>) -> Vec<ExperimentEvent> {
    let events = client.stream_experiment_events(id, after).await.unwrap();
    assert_eq!(events.experiment_id(), id);
    events.map(Result::unwrap).collect().await
}

/// The `seq` of each result in `events`, and whether the last one ends the experiment.
fn outline(events: &[ExperimentEvent]) -> (Vec<u64>, bool) {
    let seqs = events
        .iter()
        .filter_map(|event| match event {
            ExperimentEvent::ItemCompleted { result } => Some(result.seq),
            _ => None,
        })
        .collect();
    let ended = matches!(
        events.last(),
        Some(ExperimentEvent::ExperimentFinished { .. })
    );
    (seqs, ended)
}

#[tokio::test]
async fn an_experiment_is_started_followed_compared_and_deleted() {
    let client = start(false).await;
    let dataset_id = dataset(&client).await;

    let first = client
        .start_experiment(&request(&dataset_id))
        .await
        .unwrap();
    assert_ne!(first.status, ExperimentStatus::Pending);
    let events = follow(&client, &first.id, None).await;
    assert_eq!(outline(&events), (vec![1, 2], true));
    let Some(ExperimentEvent::ExperimentFinished { experiment }) = events.last() else {
        unreachable!("the stream ends with the experiment");
    };
    assert_eq!(experiment.status, ExperimentStatus::Completed);
    // Resumed after the first result, the stream sends only the second.
    let events = follow(&client, &first.id, Some(1)).await;
    assert_eq!(outline(&events), (vec![2], true));

    let read = client.get_experiment(&first.id).await.unwrap().unwrap();
    assert_eq!(read.status, ExperimentStatus::Completed);
    let items = client
        .list_experiment_items(&first.id, &page())
        .await
        .unwrap();
    assert_eq!(items.items.len(), 2);

    let second = client
        .start_experiment(&request(&dataset_id))
        .await
        .unwrap();
    follow(&client, &second.id, None).await;
    let listed = client
        .list_experiments(Some(&dataset_id), &page())
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 2);
    let elsewhere = DatasetId::try_from("ds_elsewhere").unwrap();
    let listed = client
        .list_experiments(Some(&elsewhere), &page())
        .await
        .unwrap();
    assert_eq!(listed.items, []);
    let comparison = client
        .compare_experiments(&CompareExperimentsRequest::new(
            first.id.clone(),
            vec![second.id.clone()],
        ))
        .await
        .unwrap();
    assert_eq!(comparison.baseline, first.id);
    assert_eq!(comparison.items.items.len(), 2);

    // A finished experiment cannot be cancelled; a delete removes it, and again is fine.
    let err = client.cancel_experiment(&first.id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    client.delete_experiment(&first.id).await.unwrap();
    assert!(client.get_experiment(&first.id).await.unwrap().is_none());
    client.delete_experiment(&first.id).await.unwrap();
    let err = client
        .stream_experiment_events(&first.id, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn refused_starts_keep_the_servers_error_code() {
    let client = start(false).await;
    let dataset_id = dataset(&client).await;
    let mut unknown = request(&dataset_id);
    unknown.scorers = vec![ScorerName::from_static("nobody")];
    let err = client.start_experiment(&unknown).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let missing = request(&DatasetId::try_from("ds_missing").unwrap());
    let err = client.start_experiment(&missing).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn only_tenant_owners_may_use_experiments() {
    let client = start(true).await;
    let err = client.list_experiments(None, &page()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::PolicyDenied);
    let id = ExperimentId::try_from("exp_1").unwrap();
    let err = client
        .stream_experiment_events(&id, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::PolicyDenied);
}

/// The SSE frame of a result of `exp_1` with `seq`.
fn result_frame(seq: u64) -> Event {
    let mut result = ItemResult::new(
        ExperimentId::try_from("exp_1").unwrap(),
        DatasetItemId::try_from(format!("dsi_{seq}")).unwrap(),
        DatasetVersion::FIRST,
        ItemStatus::Completed,
    );
    result.seq = seq;
    let event = ExperimentEvent::ItemCompleted {
        result: Box::new(result),
    };
    Event::default()
        .id(seq.to_string())
        .data(serde_json::to_string(&event).unwrap())
}

fn finished_frame() -> Event {
    let experiment = Experiment::from_request(
        TenantId::local(),
        ExperimentId::try_from("exp_1").unwrap(),
        request(&DatasetId::try_from("ds_1").unwrap()),
        DatasetVersion::FIRST,
    );
    let event = ExperimentEvent::ExperimentFinished {
        experiment: Box::new(experiment),
    };
    Event::default().data(serde_json::to_string(&event).unwrap())
}

/// A server whose experiment stream sends `first` and closes; a reconnection answers
/// what `then` makes of its `Last-Event-ID`. Returns its client (quick to reconnect)
/// and the `Last-Event-ID` of each connection.
async fn flaky_server(
    first: Vec<Event>,
    then: fn(Option<String>) -> axum::response::Response,
) -> (Client, Arc<Mutex<Vec<Option<String>>>>) {
    let seen: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
    let recorded = Arc::clone(&seen);
    let events = move |headers: HeaderMap| {
        let recorded = Arc::clone(&recorded);
        let first = first.clone();
        async move {
            let last = headers
                .get("last-event-id")
                .map(|v| v.to_str().unwrap().to_owned());
            let reconnect = !recorded.lock().unwrap().is_empty();
            recorded.lock().unwrap().push(last.clone());
            if reconnect {
                then(last)
            } else {
                Sse::new(stream::iter(first.into_iter().map(Ok::<_, Infallible>))).into_response()
            }
        }
    };
    let router = axum::Router::new().route("/v1/experiments/{id}/events", get(events));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::new(&format!("http://{addr}"))
        .unwrap()
        .with_reconnect(ReconnectPolicy::default().initial_backoff(Duration::from_millis(10)));
    (client, seen)
}

/// Every item of the stream of `exp_1`, to its end.
async fn drain(client: &Client) -> Vec<krusta_core::Result<ExperimentEvent>> {
    let id = ExperimentId::try_from("exp_1").unwrap();
    let stream = client.stream_experiment_events(&id, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), stream.collect())
        .await
        .unwrap()
}

#[tokio::test]
async fn a_dropped_experiment_stream_resumes_after_its_last_result() {
    // The first connection sends result 1 and an event of a newer server, then closes;
    // a reconnection replays everything stored, which the stream must not yield twice.
    let newer = Event::default().data(r#"{"type":"something_new"}"#);
    let (client, seen) = flaky_server(vec![result_frame(1), newer], |_| {
        let frames = [result_frame(1), result_frame(2), finished_frame()];
        Sse::new(stream::iter(frames.into_iter().map(Ok::<_, Infallible>))).into_response()
    })
    .await;
    let events: Vec<ExperimentEvent> = drain(&client)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    assert_eq!(outline(&events), (vec![1, 2], true));
    assert_eq!(events[1], ExperimentEvent::Unknown);
    // The newer event did not move the resume point.
    assert_eq!(*seen.lock().unwrap(), [None, Some("1".to_owned())]);
}

#[tokio::test]
async fn a_stream_of_a_deleted_experiment_ends_with_not_found() {
    let (client, _) = flaky_server(vec![result_frame(1)], |_| {
        let body =
            json!({"error": {"code": "not_found", "message": "experiment `exp_1` not found"}});
        (StatusCode::NOT_FOUND, axum::Json(body)).into_response()
    })
    .await;
    let mut items = drain(&client).await.into_iter();
    assert!(matches!(
        items.next(),
        Some(Ok(ExperimentEvent::ItemCompleted { .. }))
    ));
    let err = items.next().unwrap().unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
    assert!(items.next().is_none());
}
