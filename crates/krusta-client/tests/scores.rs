//! The feedback and score calls of the client against a real `krusta_server::Server`
//! (RFC 0017).
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use krusta_client::Client;
use krusta_core::ErrorCode;
use krusta_core::connector::RunStore;
use krusta_core::feedback::{
    FeedbackRequest, FeedbackValue, ScoreAggregateQuery, ScoreDimension, ScoreFilter, ScoreMeasure,
    ScoreSourceKind, ScoreTarget, ScoreUpdate,
};
use krusta_core::id::{AgentId, AnnotationQueueId, ExperimentId, ScorerName};
use krusta_core::memory::{MemoryScoreStore, MemoryStore};
use krusta_core::observe::{GroupValue, NumericAgg};
use krusta_core::page::PageRequest;
use krusta_core::principal::PrincipalKey;
use krusta_core::run::Run;
use krusta_core::time::Timestamp;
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
        .scorer(Arc::new(krusta_evals::checks::equals_expected()))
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

/// A change to a filter and whether the feedback then still matches.
type Case = (fn(&mut ScoreFilter), bool);

#[tokio::test]
async fn every_score_filter_reaches_the_server() {
    let (client, run) = start().await;
    let sent = client
        .send_feedback(&[thumbs(true).with_run(run.id.clone())])
        .await
        .unwrap();
    let record = &sent.scores[0];

    // Every filter reaches the server, by name and in its wire format.
    let matches = |filter: ScoreFilter| {
        let client = client.clone();
        async move {
            !client
                .list_scores(&filter, &page())
                .await
                .unwrap()
                .items
                .is_empty()
        }
    };
    let cases: [Case; 8] = [
        (
            |f| f.run_id = Some(krusta_core::id::RunId::generate()),
            false,
        ),
        (
            |f| f.scorer = Some(ScorerName::try_from("thumbs").unwrap()),
            true,
        ),
        (
            |f| f.scorer = Some(ScorerName::try_from("stars").unwrap()),
            false,
        ),
        (|f| f.trace_id = Some(TraceId::from_u128(0xabc)), true),
        (|f| f.trace_id = Some(TraceId::from_u128(0xdef)), false),
        (
            |f| f.author = Some(PrincipalKey::try_from("user:x").unwrap()),
            false,
        ),
        (
            |f| f.experiment_id = Some(ExperimentId::try_from("exp_1").unwrap()),
            false,
        ),
        (
            |f| f.queue_id = Some(AnnotationQueueId::try_from("aq_1").unwrap()),
            false,
        ),
    ];
    for (set, expected) in cases {
        let mut filter = ScoreFilter::default();
        set(&mut filter);
        assert_eq!(matches(filter.clone()).await, expected, "{filter:?}");
    }
    let mut from = ScoreFilter::default();
    from.from = Some(record.created_at);
    assert!(matches(from).await, "`from` is inclusive, in milliseconds");
    let mut from = ScoreFilter::default();
    from.from = Some(krusta_core::time::Timestamp(
        record.created_at.as_millis() + 1,
    ));
    assert!(!matches(from).await, "`from` is in milliseconds");
    let mut to = ScoreFilter::default();
    to.to = Some(record.created_at);
    assert!(!matches(to).await, "`to` is exclusive, in milliseconds");
    let mut to = ScoreFilter::default();
    to.to = Some(krusta_core::time::Timestamp(
        record.created_at.as_millis() + 1,
    ));
    assert!(matches(to).await, "`to` is in milliseconds");
}

#[tokio::test]
async fn scores_are_aggregated() {
    let (client, run) = start().await;
    client
        .send_feedback(&[thumbs(true).with_run(run.id.clone())])
        .await
        .unwrap();
    let now = Timestamp::now().0;
    let mut filter = ScoreFilter::default();
    filter.from = Some(Timestamp(now - 3_600_000));
    filter.to = Some(Timestamp(now + 60_000));
    let query = ScoreAggregateQuery::new(
        filter,
        vec![
            ScoreMeasure::Count,
            ScoreMeasure::Value {
                agg: NumericAgg::Avg,
            },
        ],
    )
    .unwrap()
    .with_group_by(vec![ScoreDimension::Scorer])
    .unwrap();
    let result = client.score_stats(&query).await.unwrap();
    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0].group,
        vec![Some(GroupValue::String("thumbs".into()))]
    );
    assert_eq!(result.rows[0].values, vec![Some(1.0), Some(1.0)]);
    assert!(!result.truncated);
}

#[tokio::test]
async fn feedback_is_updated() {
    let (client, run) = start().await;
    let sent = client
        .send_feedback(&[thumbs(true)
            .with_run(run.id.clone())
            .with_comment("Spot on.")])
        .await
        .unwrap();
    let id = sent.scores[0].id.clone();
    let update = ScoreUpdate::new()
        .with_value(FeedbackValue::Boolean { value: false })
        .with_comment("Wrong order number.");
    let changed = client.update_score(&id, &update).await.unwrap();
    assert_eq!(changed.id, id);
    assert_eq!(changed.comment.as_deref(), Some("Wrong order number."));
    assert_eq!(changed.score.value, krusta_core::score::ScoreValue::ZERO);
    assert_eq!(client.get_score(&id).await.unwrap(), Some(changed));

    // An update that clears the comment keeps the value.
    let cleared = client.update_score(&id, &ScoreUpdate::new()).await.unwrap();
    assert_eq!(cleared.comment, None);
    assert_eq!(cleared.score.value, krusta_core::score::ScoreValue::ZERO);

    client.delete_score(&id).await.unwrap();
    let missing = client
        .update_score(&id, &ScoreUpdate::new())
        .await
        .unwrap_err();
    assert_eq!(missing.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn registered_scorers_are_listed() {
    let (client, _) = start().await;
    let scorers = client.list_scorers().await.unwrap();
    let names: Vec<&str> = scorers.items.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["equals_expected"]);
    assert_eq!(scorers.next_cursor, None);
}
