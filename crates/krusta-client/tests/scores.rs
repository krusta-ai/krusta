//! The feedback and score calls of the client against a real `krusta_server::Server`
//! (RFC 0017).
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use krusta_client::Client;
use krusta_core::ErrorCode;
use krusta_core::connector::RunStore;
use krusta_core::feedback::{
    FeedbackRequest, FeedbackValue, ScoreFilter, ScoreSourceKind, ScoreTarget,
};
use krusta_core::id::{AgentId, ScorerName};
use krusta_core::memory::{MemoryScoreStore, MemoryStore};
use krusta_core::page::PageRequest;
use krusta_core::run::Run;
use krusta_core::trace::{SpanId, TraceId};
use krusta_server::{Server, axum};

/// A server keeping runs and scores in memory, without authentication, its client and
/// a stored traced run.
async fn start() -> (Client, Run) {
    let store = Arc::new(MemoryStore::default());
    let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
    run.trace_id = Some(TraceId::from_u128(0xabc));
    run.root_span_id = Some(SpanId::from_u64(7));
    store.put_run(&run).await.unwrap();
    let server = Server::builder()
        .store(store)
        .scores(Arc::new(MemoryScoreStore::default()))
        .build()
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
    (Client::new(&format!("http://{addr}")).unwrap(), run)
}

fn page() -> PageRequest {
    PageRequest {
        limit: 50,
        cursor: None,
    }
}

fn thumbs(up: bool) -> FeedbackRequest {
    FeedbackRequest::new(
        ScorerName::try_from("thumbs").unwrap(),
        FeedbackValue::Boolean { value: up },
    )
}

#[tokio::test]
async fn feedback_is_sent_listed_read_and_deleted() {
    let (client, run) = start().await;
    let sent = client
        .send_feedback(&[thumbs(true)
            .with_run(run.id.clone())
            .with_comment("Spot on.")])
        .await
        .unwrap();
    let record = &sent.scores[0];
    assert_eq!(
        record.target,
        ScoreTarget::Trace {
            trace_id: TraceId::from_u128(0xabc),
            span_id: Some(SpanId::from_u64(7)),
            run_id: Some(run.id.clone()),
        }
    );
    assert_eq!(record.comment.as_deref(), Some("Spot on."));

    let of_run = client.list_run_scores(&run.id, &page()).await.unwrap();
    assert_eq!(of_run.items, sent.scores);
    let of_trace = client
        .list_trace_scores(&TraceId::from_u128(0xabc), &page())
        .await
        .unwrap();
    assert_eq!(of_trace.items, sent.scores);
    let mut filter = ScoreFilter::default();
    filter.source = Some(ScoreSourceKind::Feedback);
    filter.run_id = Some(run.id.clone());
    assert_eq!(
        client.list_scores(&filter, &page()).await.unwrap().items,
        sent.scores
    );
    filter.source = Some(ScoreSourceKind::Online);
    let online = client.list_scores(&filter, &page()).await.unwrap();
    assert_eq!(online.items, []);

    assert_eq!(
        client.get_score(&record.id).await.unwrap().as_ref(),
        Some(record)
    );
    client.delete_score(&record.id).await.unwrap();
    assert_eq!(client.get_score(&record.id).await.unwrap(), None);
    client.delete_score(&record.id).await.unwrap();
}

#[tokio::test]
async fn feedback_batches_are_checked() {
    let (client, run) = start().await;
    let err = client.send_feedback(&[]).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let err = client
        .send_feedback(&vec![thumbs(true).with_run(run.id.clone()); 101])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let unknown = krusta_core::id::RunId::generate();
    let err = client
        .send_feedback(&[thumbs(true).with_run(unknown)])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}
