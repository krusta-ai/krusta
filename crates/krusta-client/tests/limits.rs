//! Size limits of the client against servers that send too much (AGENTS.md rule 30).
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use krusta_client::Client;
use krusta_core::ErrorCode;
use krusta_core::id::RunId;
use krusta_server::axum;
use krusta_server::axum::body::{Body, Bytes};
use krusta_server::axum::http::{StatusCode, header};
use krusta_server::axum::response::{IntoResponse, Response};
use krusta_server::axum::routing::get;

/// Longest a test waits.
const GUARD: Duration = Duration::from_secs(5);
/// The limit the tests set; every body they send is valid but larger.
const LIMIT: usize = 1024;

async fn serve(router: axum::Router) -> Client {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Client::new(&format!("http://{addr}"))
        .unwrap()
        .with_max_response_bytes(LIMIT)
        .unwrap()
        .with_max_event_bytes(LIMIT)
        .unwrap()
}

/// `json` followed by `pad` spaces: still valid JSON, but longer than [`LIMIT`].
fn padded(json: &str, pad: usize) -> String {
    format!("{json}{}", " ".repeat(pad))
}

/// A body sent in small chunks, so it carries no `Content-Length`.
fn chunked(text: String) -> Body {
    let chunks: Vec<Result<Bytes, Infallible>> = text
        .into_bytes()
        .chunks(100)
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    Body::from_stream(futures_util::stream::iter(chunks))
}

#[tokio::test]
async fn a_body_over_the_limit_fails_with_backend() {
    let agents = || async { padded(r#"{"items": []}"#, 4 * LIMIT) };
    let client = serve(axum::Router::new().route("/v1/agents", get(agents))).await;
    let err = tokio::time::timeout(GUARD, client.list_agents())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(err.message().contains("1024 byte limit"), "{err}");
    // A body under the limit still reads.
    let client = client.with_max_response_bytes(8 * LIMIT).unwrap();
    assert_eq!(client.list_agents().await.unwrap().len(), 0);
}

#[tokio::test]
async fn a_chunked_body_over_the_limit_fails_with_backend() {
    let agents = || async { chunked(padded(r#"{"items": []}"#, 4 * LIMIT)) };
    let client = serve(axum::Router::new().route("/v1/agents", get(agents))).await;
    let err = tokio::time::timeout(GUARD, client.list_agents())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
}

#[tokio::test]
async fn an_error_body_over_the_limit_is_not_read() {
    // A valid `not_found` envelope would read as absence; over the limit it is not read,
    // so the error comes from the status alone.
    let run = || async {
        let body = format!(
            r#"{{"error": {{"code": "not_found", "message": "{}"}}}}"#,
            "x".repeat(4 * LIMIT)
        );
        (StatusCode::NOT_FOUND, chunked(body))
    };
    let client = serve(axum::Router::new().route("/v1/runs/{id}", get(run))).await;
    let err = tokio::time::timeout(GUARD, client.get_run(&RunId::try_from("run_1").unwrap()))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound, "{err}");
    assert!(err.message().contains("HTTP 404"), "{err}");
}

/// An event stream response whose body is `body`, then nothing.
fn event_stream(body: String) -> Response {
    let first = futures_util::stream::iter([Ok::<_, Infallible>(Bytes::from(body))]);
    let body = Body::from_stream(first.chain(futures_util::stream::pending()));
    ([(header::CONTENT_TYPE, "text/event-stream")], body).into_response()
}

/// A server whose events route answers `body` and counts its calls.
async fn events_server(body: &'static str, pad: usize) -> (Client, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let events = move || {
        counter.fetch_add(1, Ordering::SeqCst);
        async move { event_stream(padded(body, pad)) }
    };
    let router = axum::Router::new().route("/v1/runs/{id}/events", get(events));
    (serve(router).await, calls)
}

#[tokio::test]
async fn an_event_over_the_limit_ends_the_stream_without_reconnecting() {
    // The start of a valid envelope, padded inside its JSON.
    let (client, calls) = events_server(
        "data: {\"run_id\": \"run_1\", \"seq\": 0, \"type\": \"run_started\"",
        4 * LIMIT,
    )
    .await;
    // The event never ends: the limit trips while it is still being read, before the idle
    // limit (default one minute) could.
    let run = RunId::try_from("run_1").unwrap();
    let mut stream = client.stream_run_events(&run, None).await.unwrap();
    let err = tokio::time::timeout(GUARD, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(err.message().contains("max_event_bytes"), "{err}");
    assert!(stream.next().await.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no reconnection");
}

#[tokio::test]
async fn a_complete_event_under_the_limit_reads() {
    let (client, _) = events_server(
        "data: {\"run_id\": \"run_1\", \"seq\": 0, \"type\": \"run_started\"}\n\n",
        0,
    )
    .await;
    let run = RunId::try_from("run_1").unwrap();
    let mut stream = client.stream_run_events(&run, None).await.unwrap();
    let first = tokio::time::timeout(GUARD, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.seq, 0);
}

#[tokio::test]
async fn events_before_an_oversized_one_are_still_yielded() {
    // A valid event, then an oversized one, sent as one chunk.
    let (client, calls) = events_server(
        "data: {\"run_id\": \"run_1\", \"seq\": 0, \"type\": \"run_started\"}\n\n\
         data: {\"run_id\": \"run_1\", \"seq\": 1, \"type\": \"run_started\"",
        4 * LIMIT,
    )
    .await;
    let run = RunId::try_from("run_1").unwrap();
    let mut stream = client.stream_run_events(&run, None).await.unwrap();
    let first = tokio::time::timeout(GUARD, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.seq, 0);
    let err = tokio::time::timeout(GUARD, stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(stream.next().await.is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1, "no reconnection");
}
