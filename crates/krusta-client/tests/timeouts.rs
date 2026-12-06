//! Time limits of the client against servers that stall (AGENTS.md rule 30).
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::convert::Infallible;
use std::error::Error as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use krusta_client::{Client, RUN_ID_HEADER, ReconnectPolicy};
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::id::{AgentId, RunId};
use krusta_core::run::{RunStatus, Usage};
use krusta_core::{Error, ErrorCode};
use krusta_server::axum;
use krusta_server::axum::http::HeaderMap;
use krusta_server::axum::response::IntoResponse;
use krusta_server::axum::response::sse::{Event, KeepAlive, Sse};
use krusta_server::axum::routing::{get, post};

/// Longest a test waits: without the client's own limits, the calls below never end.
const GUARD: Duration = Duration::from_secs(5);
const SHORT: Duration = Duration::from_millis(200);
const LONG: Duration = Duration::from_secs(60);

/// A server that accepts connections, reads nothing and never answers.
async fn silent_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            open.push(socket);
        }
    });
    format!("http://{addr}")
}

/// A server whose run streams send their headers, then nothing (a keep-alive comment
/// every `keep_alive`, when set).
async fn idle_stream_server(keep_alive: Option<Duration>) -> String {
    let handler = move || async move {
        let sse = Sse::new(futures_util::stream::pending::<Result<Event, Infallible>>());
        let headers = [(RUN_ID_HEADER, "run_1")];
        match keep_alive {
            Some(interval) => {
                (headers, sse.keep_alive(KeepAlive::new().interval(interval))).into_response()
            }
            None => (headers, sse).into_response(),
        }
    };
    let router = axum::Router::new().route("/v1/agents/{id}/runs", post(handler));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

fn request() -> CreateRunRequest {
    CreateRunRequest {
        messages: vec![InputMessage::user("hi")],
        thread_id: None,
        resource_id: None,
    }
}

fn agent() -> AgentId {
    AgentId::try_from("assistant").unwrap()
}

fn assert_timeout(err: &Error) {
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
    assert!(err.source().is_some(), "the cause is kept: {err:?}");
}

#[tokio::test]
async fn a_request_to_a_server_that_never_answers_times_out() {
    let client = Client::new(&silent_server().await)
        .unwrap()
        .with_request_timeout(SHORT)
        .unwrap();
    let run = RunId::try_from("run_1").unwrap();
    let err = tokio::time::timeout(GUARD, client.get_run(&run))
        .await
        .unwrap()
        .unwrap_err();
    assert_timeout(&err);
}

#[tokio::test]
async fn create_run_has_its_own_limit() {
    let client = Client::new(&silent_server().await)
        .unwrap()
        .with_request_timeout(LONG)
        .unwrap()
        .with_run_timeout(SHORT)
        .unwrap();
    let err = tokio::time::timeout(GUARD, client.create_run(&agent(), &request()))
        .await
        .unwrap()
        .unwrap_err();
    assert_timeout(&err);
}

#[tokio::test]
async fn a_stream_whose_headers_never_come_times_out() {
    let client = Client::new(&silent_server().await)
        .unwrap()
        .with_request_timeout(LONG)
        .unwrap()
        .with_stream_idle_timeout(SHORT)
        .unwrap();
    let err = tokio::time::timeout(GUARD, client.stream_run(&agent(), &request()))
        .await
        .unwrap()
        .unwrap_err();
    assert_timeout(&err);
}

#[tokio::test]
async fn an_idle_event_stream_times_out() {
    let client = Client::new(&idle_stream_server(None).await)
        .unwrap()
        .with_request_timeout(LONG)
        .unwrap()
        .with_stream_idle_timeout(SHORT)
        .unwrap()
        .with_reconnect(ReconnectPolicy::default().max_retries(0));
    let mut stream = client.stream_run(&agent(), &request()).await.unwrap();
    let err = tokio::time::timeout(GUARD, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_timeout(&err);
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn keep_alives_hold_a_stream_open_past_the_request_timeout() {
    let client = Client::new(&idle_stream_server(Some(Duration::from_millis(20))).await)
        .unwrap()
        .with_request_timeout(Duration::from_millis(100))
        .unwrap()
        .with_stream_idle_timeout(SHORT)
        .unwrap()
        .with_reconnect(ReconnectPolicy::default().max_retries(0));
    let mut stream = client.stream_run(&agent(), &request()).await.unwrap();
    // Neither the request limit nor the idle limit ends the stream: it is still waiting.
    let waited = tokio::time::timeout(Duration::from_secs(1), stream.next()).await;
    assert!(waited.is_err(), "the stream ended: {waited:?}");
}

/// The SSE event of `seq` in run `run_1`: `run_finished` at 2, `run_started` before.
fn sse_event(seq: u64) -> Event {
    let event = if seq == 2 {
        RunEvent::RunFinished {
            status: RunStatus::Completed,
            usage: Usage::default(),
            error: None,
        }
    } else {
        RunEvent::RunStarted
    };
    let envelope = EventEnvelope {
        run_id: RunId::try_from("run_1").unwrap(),
        seq,
        event,
    };
    Event::default()
        .id(seq.to_string())
        .data(serde_json::to_string(&envelope).unwrap())
}

#[tokio::test]
async fn an_idle_stream_reconnects_after_its_last_seq() {
    // The run stream sends seq 0, then nothing, not even keep-alives.
    let run = || async {
        let events = futures_util::stream::iter([Ok::<_, Infallible>(sse_event(0))])
            .chain(futures_util::stream::pending());
        ([(RUN_ID_HEADER, "run_1")], Sse::new(events))
    };
    // The events route replays the whole run and records `Last-Event-ID`.
    let seen: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
    let recorded = Arc::clone(&seen);
    let events = move |headers: HeaderMap| {
        let recorded = Arc::clone(&recorded);
        async move {
            let last = headers
                .get("last-event-id")
                .map(|v| v.to_str().unwrap().to_owned());
            recorded.lock().unwrap().push(last);
            Sse::new(futures_util::stream::iter(
                (0..3).map(|seq| Ok::<_, Infallible>(sse_event(seq))),
            ))
        }
    };
    let router = axum::Router::new()
        .route("/v1/agents/{id}/runs", post(run))
        .route("/v1/runs/{id}/events", get(events));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let client = Client::new(&format!("http://{addr}"))
        .unwrap()
        .with_stream_idle_timeout(SHORT)
        .unwrap()
        .with_reconnect(ReconnectPolicy::default().initial_backoff(Duration::from_millis(10)));
    let stream = client.stream_run(&agent(), &request()).await.unwrap();
    let items: Vec<_> = tokio::time::timeout(GUARD, stream.collect::<Vec<_>>())
        .await
        .unwrap();
    let seqs: Vec<u64> = items.into_iter().map(|item| item.unwrap().seq).collect();
    assert_eq!(seqs, [0, 1, 2], "no seq is yielded twice");
    assert_eq!(*seen.lock().unwrap(), [Some("0".to_owned())]);
}
