//! The annotation queue calls of the client against a real `krusta_server::Server`
//! (RFC 0017): queues, entries, assignment and reviews.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use krusta_client::Client;
use krusta_core::ErrorCode;
use krusta_core::feedback::{
    AddEntriesRequest, AnswerValue, CreateQueueRequest, EntryTarget, ReviewAnswer, ReviewRequest,
    ReviewStatus, RubricField, RubricKind, ScoreFilter,
};
use krusta_core::id::{AnnotationQueueId, ScorerName};
use krusta_core::memory::{MemoryScoreStore, MemoryStore};
use krusta_core::page::PageRequest;
use krusta_core::principal::PrincipalKey;
use krusta_core::trace::TraceId;
use krusta_server::{Server, axum};

/// A server keeping scores and queues in memory, without authentication, and its client.
async fn start() -> Client {
    let server = Server::builder()
        .store(Arc::new(MemoryStore::default()))
        .scores(Arc::new(MemoryScoreStore::default()))
        .build()
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
    Client::new(&format!("http://{addr}")).unwrap()
}

fn page() -> PageRequest {
    PageRequest {
        limit: 50,
        cursor: None,
    }
}

fn new_queue() -> CreateQueueRequest {
    CreateQueueRequest::new(
        "support answers",
        vec![RubricField::new(ScorerName::from_static("correct"), RubricKind::Boolean).required()],
    )
    .with_description("Weekly sample")
}

fn entries(traces: &[u128]) -> AddEntriesRequest {
    AddEntriesRequest::new(
        traces
            .iter()
            .map(|n| EntryTarget::new(TraceId::from_u128(*n), None))
            .collect(),
    )
}

#[tokio::test]
async fn queues_are_created_listed_read_and_deleted() {
    let client = start().await;
    let queue = client.create_queue(&new_queue()).await.unwrap();
    assert_eq!(queue.name, "support answers");
    assert_eq!(queue.description.as_deref(), Some("Weekly sample"));

    let listed = client.list_queues(&page()).await.unwrap();
    assert_eq!(listed.items, std::slice::from_ref(&queue));
    assert_eq!(
        client.get_queue(&queue.id).await.unwrap(),
        Some(queue.clone())
    );

    client.delete_queue(&queue.id).await.unwrap();
    assert_eq!(client.get_queue(&queue.id).await.unwrap(), None);
    assert_eq!(client.list_queues(&page()).await.unwrap().items, Vec::new());
}

#[tokio::test]
async fn bad_requests_fail_before_they_are_sent() {
    let client = start().await;
    let no_rubric = CreateQueueRequest::new("empty", Vec::new());
    let err = client.create_queue(&no_rubric).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let queue = client.create_queue(&new_queue()).await.unwrap();
    let twice = client
        .add_queue_entries(&queue.id, &entries(&[1, 1]))
        .await
        .unwrap_err();
    assert_eq!(twice.code(), ErrorCode::InvalidInput);
    let none = client
        .add_queue_entries(&queue.id, &entries(&[]))
        .await
        .unwrap_err();
    assert_eq!(none.code(), ErrorCode::InvalidInput);

    let unknown = client
        .list_queue_entries(&queue.id, Some(ReviewStatus::Unknown), &page())
        .await
        .unwrap_err();
    assert_eq!(unknown.code(), ErrorCode::InvalidInput);
}

#[tokio::test]
async fn entries_are_added_assigned_reviewed_and_listed_by_status() {
    let client = start().await;
    let queue = client.create_queue(&new_queue()).await.unwrap();
    client
        .add_queue_entries(&queue.id, &entries(&[1, 2]))
        .await
        .unwrap();

    let all = client
        .list_queue_entries(&queue.id, None, &page())
        .await
        .unwrap();
    let traces: Vec<TraceId> = all.items.iter().map(|e| e.trace_id.clone()).collect();
    assert_eq!(traces, [TraceId::from_u128(1), TraceId::from_u128(2)]);
    assert!(
        all.items
            .iter()
            .all(|e| e.status == ReviewStatus::NeedsReview)
    );

    let ana = PrincipalKey::try_from("user:ana").unwrap();
    let first = TraceId::from_u128(1);
    client
        .assign_queue_entry(&queue.id, &first, Some(&ana))
        .await
        .unwrap();
    let assigned = client
        .list_queue_entries(&queue.id, None, &page())
        .await
        .unwrap();
    assert_eq!(assigned.items[0].assigned_to, Some(ana));
    client
        .assign_queue_entry(&queue.id, &first, None)
        .await
        .unwrap();
    let cleared = client
        .list_queue_entries(&queue.id, None, &page())
        .await
        .unwrap();
    assert_eq!(cleared.items[0].assigned_to, None);

    let review = ReviewRequest::new(vec![
        ReviewAnswer::new(
            ScorerName::from_static("correct"),
            AnswerValue::Boolean { value: true },
        )
        .with_comment("Right refund."),
    ]);
    let reviewed = client
        .review_queue_entry(&queue.id, &first, &review)
        .await
        .unwrap();
    assert_eq!(reviewed.status, ReviewStatus::Reviewed);

    let done = client
        .list_queue_entries(&queue.id, Some(ReviewStatus::Reviewed), &page())
        .await
        .unwrap();
    assert_eq!(done.items, [reviewed]);
    let waiting = client
        .list_queue_entries(&queue.id, Some(ReviewStatus::NeedsReview), &page())
        .await
        .unwrap();
    assert_eq!(waiting.items.len(), 1);
    assert_eq!(waiting.items[0].trace_id, TraceId::from_u128(2));

    // The review wrote one score, found by its queue.
    let mut filter = ScoreFilter::default();
    filter.queue_id = Some(queue.id.clone());
    let scores = client.list_scores(&filter, &page()).await.unwrap();
    assert_eq!(scores.items.len(), 1);
    assert_eq!(scores.items[0].comment.as_deref(), Some("Right refund."));
}

#[tokio::test]
async fn a_missing_queue_or_entry_is_not_found() {
    let client = start().await;
    let missing = AnnotationQueueId::generate();
    assert_eq!(client.get_queue(&missing).await.unwrap(), None);
    let review = ReviewRequest::new(vec![ReviewAnswer::new(
        ScorerName::from_static("correct"),
        AnswerValue::Boolean { value: true },
    )]);
    let err = client
        .review_queue_entry(&missing, &TraceId::from_u128(1), &review)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    let err = client
        .list_queue_entries(&missing, None, &page())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    let queue = client.create_queue(&new_queue()).await.unwrap();
    let err = client
        .assign_queue_entry(&queue.id, &TraceId::from_u128(9), None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
    let err = client
        .review_queue_entry(&queue.id, &TraceId::from_u128(9), &review)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}
