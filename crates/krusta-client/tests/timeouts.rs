//! Time limits of the client against servers that stall (AGENTS.md rule 30).
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::convert::Infallible;
use std::error::Error as _;
use std::time::Duration;

use futures_util::StreamExt;
use krusta_client::{Client, RUN_ID_HEADER, ReconnectPolicy};
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::id::{AgentId, RunId};
use krusta_core::{Error, ErrorCode};
use krusta_server::axum;
use krusta_server::axum::response::IntoResponse;
use krusta_server::axum::response::sse::{Event, KeepAlive, Sse};
use krusta_server::axum::routing::post;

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
