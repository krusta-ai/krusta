//! Conformance checks for the annotation queue methods of [`ScoreStore`] (RFC 0017,
//! "Annotation queues"). A backend implements all of them or none, so they run apart from
//! [`run_all`](super::run_all), through [`run_queues`].

use std::future::Future;
use std::time::Duration;

use krusta_core::ErrorCode;
use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{
    AnnotationQueue, CreateQueueRequest, EntryTarget, MAX_QUEUE_BATCH, QueueEntry, ReviewStatus,
    RubricField, RubricKind, ScoreFilter, ScoreRecord, ScoreSource, ScoreTarget,
};
use krusta_core::id::{AnnotationQueueId, ScorerName, TenantId};
use krusta_core::page::PageRequest;
use krusta_core::principal::PrincipalKey;
use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
use krusta_core::time::Timestamp;
use krusta_core::trace::{SpanId, TraceId};

use super::{author, code, tenant};

/// Runs every annotation queue check against stores from `make`.
///
/// `wait` must sleep for the given duration, for example `tokio::time::sleep`: one check
/// adds entries a few milliseconds apart to see them listed oldest first.
pub async fn run_queues<S, F, W, Fut>(make: F, wait: W)
where
    S: ScoreStore,
    F: Fn() -> S,
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    queues_round_trip(make()).await;
    queues_list_newest_first(make()).await;
    deleting_a_queue_deletes_its_entries(make()).await;
    entries_are_added_once_and_listed_oldest_first(make(), &wait).await;
    entries_filter_by_status_and_refuse_bad_batches(make()).await;
    entries_are_assigned(make()).await;
    entries_are_read_one_at_a_time(make()).await;
    absent_queues_and_entries_are_not_found(make()).await;
    reviews_replace_the_reviewers_records(make()).await;
    anonymous_reviews_replace_each_other(make()).await;
    broken_reviews_write_nothing(make()).await;
    queues_never_cross_tenants(make()).await;
}

fn queue(tenant: &TenantId, name: &str, at: i64) -> AnnotationQueue {
    let rubric = vec![
        RubricField::new(scorer("correct"), RubricKind::Boolean).required(),
        RubricField::new(scorer("tone"), RubricKind::Scale { min: 1.0, max: 5.0 })
            .with_description("How warm the answer is."),
        RubricField::new(
            scorer("topic"),
            RubricKind::Label {
                options: vec!["billing".into(), "shipping".into()],
            },
        ),
    ];
    AnnotationQueue::new(
        tenant.clone(),
        AnnotationQueueId::generate(),
        CreateQueueRequest::new(name, rubric).with_description("Answers to check."),
        Timestamp(at),
    )
}

fn scorer(name: &str) -> ScorerName {
    ScorerName::try_from(name).expect("ScorerName::try_from")
}

fn trace(n: u128) -> TraceId {
    TraceId::from_u128(n)
}

fn entries(traces: impl IntoIterator<Item = u128>) -> Vec<EntryTarget> {
    traces
        .into_iter()
        .map(|n| EntryTarget::new(trace(n), None))
        .collect()
}

/// The answer `field` = 0.5 of `by` about `trace` in `queue`.
fn answer(
    queue: &AnnotationQueue,
    field: &str,
    trace: &TraceId,
    by: Option<&PrincipalKey>,
) -> ScoreRecord {
    let score = Score::new(
        scorer(field),
        ScoreValue::try_from(0.5).expect("ScoreValue::try_from"),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Human,
    );
    ScoreRecord::new(
        queue.tenant_id.clone(),
        ScoreTarget::Trace {
            trace_id: trace.clone(),
            span_id: None,
            run_id: None,
        },
        ScoreSource::Annotation {
            queue_id: queue.id.clone(),
        },
        score,
        by.cloned(),
        Timestamp::now(),
    )
    .expect("ScoreRecord::new")
}

async fn put(store: &impl ScoreStore, queue: &AnnotationQueue) {
    store.put_queue(queue).await.expect("put_queue");
}

/// Every queue of `tenant`, through pages of `limit`.
async fn all_queues(
    store: &impl ScoreStore,
    tenant: &TenantId,
    limit: u32,
) -> Vec<AnnotationQueue> {
    let mut all = Vec::new();
    let mut page = PageRequest::first(limit);
    loop {
        let got = store.list_queues(tenant, &page).await.expect("list_queues");
        assert!(
            got.items.len() <= limit as usize,
            "a page holds at most `limit`"
        );
        all.extend(got.items);
        match got.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return all,
        }
    }
}

/// Every entry of `queue` in `status` (all when `None`), through pages of `limit`.
async fn all_entries(
    store: &impl ScoreStore,
    queue: &AnnotationQueue,
    status: Option<ReviewStatus>,
    limit: u32,
) -> Vec<QueueEntry> {
    let mut all = Vec::new();
    let mut page = PageRequest::first(limit);
    loop {
        let got = store
            .list_queue_entries(&queue.tenant_id, &queue.id, status, &page)
            .await
            .expect("list_queue_entries");
        assert!(
            got.items.len() <= limit as usize,
            "a page holds at most `limit`"
        );
        all.extend(got.items);
        match got.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return all,
        }
    }
}

/// The records written by reviews in `queue`, in id order.
async fn review_scores(store: &impl ScoreStore, queue: &AnnotationQueue) -> Vec<ScoreRecord> {
    let mut filter = ScoreFilter::default();
    filter.queue_id = Some(queue.id.clone());
    let page = PageRequest::first(1000);
    let mut records = store
        .list_scores(&queue.tenant_id, &filter, &page)
        .await
        .expect("list_scores")
        .items;
    records.sort_by(|a, b| a.id.cmp(&b.id));
    records
}

fn ids(records: &[ScoreRecord]) -> Vec<String> {
    let mut ids: Vec<String> = records.iter().map(|r| r.id.to_string()).collect();
    ids.sort();
    ids
}

async fn queues_round_trip(store: impl ScoreStore) {
    let t = tenant("queue-round-trip");
    let mut q = queue(&t, "support answers", 1_000);
    put(&store, &q).await;
    let got = store.get_queue(&t, &q.id).await.expect("get_queue");
    assert_eq!(got, Some(q.clone()), "every field round-trips");

    // Written again by id: replaced.
    q.name = "renamed".into();
    q.description = None;
    q.rubric.truncate(1);
    put(&store, &q).await;
    let got = store.get_queue(&t, &q.id).await.expect("get_queue");
    assert_eq!(got, Some(q.clone()), "a queue written again is replaced");

    let absent = AnnotationQueueId::generate();
    assert_eq!(store.get_queue(&t, &absent).await.expect("get_queue"), None);

    let mut invalid = queue(&t, "invalid", 1_000);
    invalid.rubric.clear();
    assert_eq!(
        code(store.put_queue(&invalid).await),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        store.get_queue(&t, &invalid.id).await.expect("get_queue"),
        None,
        "an invalid queue is not written"
    );
}

async fn queues_list_newest_first(store: impl ScoreStore) {
    let t = tenant("queue-list");
    let mut written = Vec::new();
    for (i, at) in [3_000, 1_000, 2_000, 2_000, 5_000].into_iter().enumerate() {
        let q = queue(&t, &format!("q{i}"), at);
        put(&store, &q).await;
        written.push(q);
    }
    written.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    for limit in [1, 2, 10] {
        assert_eq!(
            all_queues(&store, &t, limit).await,
            written,
            "newest first, then by id, in pages of {limit}"
        );
    }
    let mut page = PageRequest::first(1);
    page.cursor = Some("not a cursor".into());
    assert_eq!(
        code(store.list_queues(&t, &page).await),
        ErrorCode::InvalidInput
    );
}

async fn deleting_a_queue_deletes_its_entries(store: impl ScoreStore) {
    let t = tenant("queue-delete");
    let q = queue(&t, "q", 1_000);
    put(&store, &q).await;
    store
        .add_to_queue(&t, &q.id, &entries([1, 2]))
        .await
        .expect("add_to_queue");
    let reviewer = author("user:ana");
    let record = answer(&q, "correct", &trace(1), Some(&reviewer));
    store
        .submit_review(
            &t,
            &q.id,
            &trace(1),
            Some(&reviewer),
            std::slice::from_ref(&record),
        )
        .await
        .expect("submit_review");

    store.delete_queue(&t, &q.id).await.expect("delete_queue");
    assert_eq!(store.get_queue(&t, &q.id).await.expect("get_queue"), None);
    assert_eq!(all_queues(&store, &t, 10).await, Vec::new());
    store
        .delete_queue(&t, &q.id)
        .await
        .expect("deleting an absent queue is Ok");

    // The same id again starts empty: the entries went with the queue.
    put(&store, &q).await;
    assert_eq!(
        all_entries(&store, &q, None, 10).await,
        Vec::new(),
        "entries are deleted with their queue"
    );
    assert_eq!(
        store.get_score(&t, &record.id).await.expect("get_score"),
        Some(record),
        "the scores of its reviews stay"
    );
}

async fn entries_are_added_once_and_listed_oldest_first<W, Fut>(store: impl ScoreStore, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let t = tenant("queue-entries");
    let q = queue(&t, "q", 1_000);
    put(&store, &q).await;
    let span = SpanId::from_u64(9);
    let first = vec![
        EntryTarget::new(trace(3), None),
        EntryTarget::new(trace(1), Some(span.clone())),
    ];
    store
        .add_to_queue(&t, &q.id, &first)
        .await
        .expect("add_to_queue");
    let listed = all_entries(&store, &q, None, 10).await;
    assert_eq!(listed.len(), 2);
    assert_eq!(
        listed
            .iter()
            .map(|e| e.trace_id.clone())
            .collect::<Vec<_>>(),
        vec![trace(1), trace(3)],
        "one batch shares `added_at`, so it is listed by trace id"
    );
    let one = &listed[0];
    assert_eq!(one.queue_id, q.id);
    assert_eq!(one.span_id, Some(span));
    assert_eq!(one.status, ReviewStatus::NeedsReview);
    assert!(one.assigned_to.is_none() && one.reviewed_by.is_none() && one.reviewed_at.is_none());

    // Review trace 1, then add it again with another span: it is left as it is.
    let reviewer = author("user:ana");
    store
        .submit_review(
            &t,
            &q.id,
            &trace(1),
            Some(&reviewer),
            &[answer(&q, "correct", &trace(1), Some(&reviewer))],
        )
        .await
        .expect("submit_review");
    let before = all_entries(&store, &q, None, 10).await;
    // A later call gets a later `added_at`.
    wait(Duration::from_millis(5)).await;
    store
        .add_to_queue(
            &t,
            &q.id,
            &[
                EntryTarget::new(trace(1), None),
                EntryTarget::new(trace(2), None),
            ],
        )
        .await
        .expect("add_to_queue");
    let after = all_entries(&store, &q, None, 1).await;
    assert_eq!(
        after[..2],
        before[..],
        "a trace already queued is left as it is"
    );
    assert_eq!(after.len(), 3);
    assert_eq!(
        after[2].trace_id,
        trace(2),
        "oldest first: the later call comes last"
    );
    assert!(after[2].added_at > before[1].added_at);
}

async fn entries_filter_by_status_and_refuse_bad_batches(store: impl ScoreStore) {
    let t = tenant("queue-entries-status");
    let q = queue(&t, "q", 1_000);
    put(&store, &q).await;
    store
        .add_to_queue(&t, &q.id, &entries([1, 2, 3]))
        .await
        .expect("add_to_queue");
    let reviewer = author("user:ana");
    store
        .submit_review(
            &t,
            &q.id,
            &trace(1),
            Some(&reviewer),
            &[answer(&q, "correct", &trace(1), Some(&reviewer))],
        )
        .await
        .expect("submit_review");
    let done = all_entries(&store, &q, Some(ReviewStatus::Reviewed), 10).await;
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].trace_id, trace(1));
    assert_eq!(done[0].reviewed_by, Some(reviewer));
    assert!(done[0].reviewed_at.is_some());
    let waiting = all_entries(&store, &q, Some(ReviewStatus::NeedsReview), 10).await;
    assert_eq!(
        waiting
            .iter()
            .map(|e| e.trace_id.clone())
            .collect::<Vec<_>>(),
        vec![trace(2), trace(3)]
    );

    for bad in [
        Vec::new(),
        entries(0..=MAX_QUEUE_BATCH as u128),
        entries([5, 5]),
    ] {
        assert_eq!(
            code(store.add_to_queue(&t, &q.id, &bad).await),
            ErrorCode::InvalidInput
        );
    }
    assert_eq!(
        all_entries(&store, &q, None, 10).await.len(),
        3,
        "a refused batch adds nothing"
    );
    let mut page = PageRequest::first(1);
    page.cursor = Some("not a cursor".into());
    assert_eq!(
        code(store.list_queue_entries(&t, &q.id, None, &page).await),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        code(
            store
                .list_queue_entries(
                    &t,
                    &q.id,
                    Some(ReviewStatus::Unknown),
                    &PageRequest::first(1)
                )
                .await
        ),
        ErrorCode::InvalidInput
    );
}

async fn entries_are_assigned(store: impl ScoreStore) {
    let t = tenant("queue-assign");
    let q = queue(&t, "q", 1_000);
    put(&store, &q).await;
    store
        .add_to_queue(&t, &q.id, &entries([1]))
        .await
        .expect("add_to_queue");
    let bea = author("user:bea");
    store
        .assign(&t, &q.id, &trace(1), Some(&bea))
        .await
        .expect("assign");
    let listed = all_entries(&store, &q, None, 10).await;
    assert_eq!(listed[0].assigned_to, Some(bea));
    store
        .assign(&t, &q.id, &trace(1), None)
        .await
        .expect("assign");
    let listed = all_entries(&store, &q, None, 10).await;
    assert_eq!(listed[0].assigned_to, None, "`None` clears it");
}

async fn entries_are_read_one_at_a_time(store: impl ScoreStore) {
    let t = tenant("queue-get-entry");
    let q = queue(&t, "q", 1_000);
    assert_eq!(
        code(store.get_queue_entry(&t, &q.id, &trace(1)).await),
        ErrorCode::NotFound,
        "an absent queue is not_found"
    );
    put(&store, &q).await;
    assert_eq!(
        store
            .get_queue_entry(&t, &q.id, &trace(1))
            .await
            .expect("get_queue_entry"),
        None,
        "an absent entry is None"
    );
    store
        .add_to_queue(&t, &q.id, &entries([1, 2]))
        .await
        .expect("add_to_queue");
    let bea = author("user:bea");
    store
        .assign(&t, &q.id, &trace(2), Some(&bea))
        .await
        .expect("assign");
    let listed = all_entries(&store, &q, None, 10).await;
    for entry in &listed {
        assert_eq!(
            store
                .get_queue_entry(&t, &q.id, &entry.trace_id)
                .await
                .expect("get_queue_entry")
                .as_ref(),
            Some(entry),
            "an entry reads back as it is listed"
        );
    }
    let other = tenant("queue-get-entry-other");
    assert_eq!(
        code(store.get_queue_entry(&other, &q.id, &trace(1)).await),
        ErrorCode::NotFound,
        "another tenant does not see the queue"
    );
    let mut in_other = q.clone();
    in_other.tenant_id = other.clone();
    put(&store, &in_other).await;
    assert_eq!(
        store
            .get_queue_entry(&other, &q.id, &trace(1))
            .await
            .expect("get_queue_entry"),
        None,
        "the same queue id in another tenant has its own entries"
    );
}

async fn absent_queues_and_entries_are_not_found(store: impl ScoreStore) {
    let t = tenant("queue-absent");
    let q = queue(&t, "q", 1_000);
    let reviewer = author("user:ana");
    let review = [answer(&q, "correct", &trace(1), Some(&reviewer))];
    // The queue does not exist yet.
    assert_eq!(
        code(store.add_to_queue(&t, &q.id, &entries([1])).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        code(store.assign(&t, &q.id, &trace(1), None).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        code(
            store
                .list_queue_entries(&t, &q.id, None, &PageRequest::first(10))
                .await
        ),
        ErrorCode::NotFound
    );
    assert_eq!(
        code(
            store
                .submit_review(&t, &q.id, &trace(1), Some(&reviewer), &review)
                .await
        ),
        ErrorCode::NotFound
    );
    // The queue exists, the entry does not.
    put(&store, &q).await;
    assert_eq!(
        code(store.assign(&t, &q.id, &trace(1), None).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        code(
            store
                .submit_review(&t, &q.id, &trace(1), Some(&reviewer), &review)
                .await
        ),
        ErrorCode::NotFound
    );
    assert_eq!(
        review_scores(&store, &q).await,
        Vec::new(),
        "nothing is written"
    );
}

async fn reviews_replace_the_reviewers_records(store: impl ScoreStore) {
    let t = tenant("queue-review");
    let q = queue(&t, "q", 1_000);
    put(&store, &q).await;
    store
        .add_to_queue(&t, &q.id, &entries([1, 2]))
        .await
        .expect("add_to_queue");
    let ana = author("user:ana");
    let bea = author("user:bea");

    let first = [
        answer(&q, "correct", &trace(1), Some(&ana)),
        answer(&q, "tone", &trace(1), Some(&ana)),
    ];
    store
        .submit_review(&t, &q.id, &trace(1), Some(&ana), &first)
        .await
        .expect("submit_review");
    let by_bea = [answer(&q, "correct", &trace(1), Some(&bea))];
    store
        .submit_review(&t, &q.id, &trace(1), Some(&bea), &by_bea)
        .await
        .expect("submit_review");
    let on_two = [answer(&q, "tone", &trace(2), Some(&ana))];
    store
        .submit_review(&t, &q.id, &trace(2), Some(&ana), &on_two)
        .await
        .expect("submit_review");

    let untouched = untouched_records(&store, &q, &ana).await;

    // Ana reviews trace 1 again and leaves `tone` out: her old `tone` is gone, the rest stays.
    let second = [answer(&q, "correct", &trace(1), Some(&ana))];
    store
        .submit_review(&t, &q.id, &trace(1), Some(&ana), &second)
        .await
        .expect("submit_review");
    let expected: Vec<ScoreRecord> = second
        .iter()
        .chain(&by_bea)
        .chain(&on_two)
        .cloned()
        .collect();
    assert_eq!(ids(&review_scores(&store, &q).await), ids(&expected));
    for kept in &untouched {
        assert_eq!(
            store
                .get_score(&t, &kept.id)
                .await
                .expect("get_score")
                .as_ref(),
            Some(kept),
            "only this queue's annotations are replaced"
        );
    }
    let listed = all_entries(&store, &q, None, 10).await;
    assert!(listed.iter().all(|e| e.status == ReviewStatus::Reviewed));
    assert_eq!(
        listed[0].reviewed_by,
        Some(ana.clone()),
        "the last reviewer"
    );

    // An empty review clears the reviewer's answers and still marks the entry.
    store
        .submit_review(&t, &q.id, &trace(2), Some(&ana), &[])
        .await
        .expect("submit_review");
    let expected: Vec<ScoreRecord> = second.iter().chain(&by_bea).cloned().collect();
    assert_eq!(ids(&review_scores(&store, &q).await), ids(&expected));
}

/// Records by `ana` about trace 1 that a review of it in `q` must not touch: her review in
/// another queue, and her feedback.
async fn untouched_records(
    store: &impl ScoreStore,
    q: &AnnotationQueue,
    ana: &PrincipalKey,
) -> [ScoreRecord; 2] {
    let t = &q.tenant_id;
    let other = queue(t, "other", 1_000);
    put(store, &other).await;
    store
        .add_to_queue(t, &other.id, &entries([1]))
        .await
        .expect("add_to_queue");
    let elsewhere = answer(&other, "tone", &trace(1), Some(ana));
    store
        .submit_review(
            t,
            &other.id,
            &trace(1),
            Some(ana),
            std::slice::from_ref(&elsewhere),
        )
        .await
        .expect("submit_review");
    let feedback = answer(q, "tone", &trace(1), Some(ana));
    let feedback = ScoreRecord::new(
        t.clone(),
        feedback.target,
        ScoreSource::Feedback,
        feedback.score,
        Some(ana.clone()),
        Timestamp::now(),
    )
    .expect("ScoreRecord::new");
    store
        .put_scores(t, std::slice::from_ref(&feedback))
        .await
        .expect("put_scores");

    [elsewhere, feedback]
}

async fn anonymous_reviews_replace_each_other(store: impl ScoreStore) {
    let t = tenant("queue-review-anonymous");
    let q = queue(&t, "q", 1_000);
    put(&store, &q).await;
    store
        .add_to_queue(&t, &q.id, &entries([2]))
        .await
        .expect("add_to_queue");
    let ana = author("user:ana");
    let by_ana = [answer(&q, "tone", &trace(2), Some(&ana))];
    store
        .submit_review(&t, &q.id, &trace(2), Some(&ana), &by_ana)
        .await
        .expect("submit_review");
    // Without authentication there is no reviewer, and an anonymous review replaces the
    // earlier anonymous one like any other (a SQL store matches a null author too).
    let anonymous = [
        answer(&q, "tone", &trace(2), None),
        answer(&q, "correct", &trace(2), None),
    ];
    store
        .submit_review(&t, &q.id, &trace(2), None, &anonymous)
        .await
        .expect("submit_review without a reviewer");
    store
        .submit_review(&t, &q.id, &trace(2), None, &anonymous[..1])
        .await
        .expect("submit_review without a reviewer");
    let expected: Vec<ScoreRecord> = by_ana.iter().chain(&anonymous[..1]).cloned().collect();
    assert_eq!(ids(&review_scores(&store, &q).await), ids(&expected));
    let listed = all_entries(&store, &q, None, 10).await;
    assert_eq!(listed[0].reviewed_by, None);
}

async fn broken_reviews_write_nothing(store: impl ScoreStore) {
    let t = tenant("queue-review-broken");
    let q = queue(&t, "q", 1_000);
    put(&store, &q).await;
    store
        .add_to_queue(&t, &q.id, &entries([1, 2]))
        .await
        .expect("add_to_queue");
    let ana = author("user:ana");
    let kept = [answer(&q, "correct", &trace(1), Some(&ana))];
    store
        .submit_review(&t, &q.id, &trace(1), Some(&ana), &kept)
        .await
        .expect("submit_review");
    let before = all_entries(&store, &q, None, 10).await;

    let other_trace = answer(&q, "tone", &trace(2), Some(&ana));
    let other_author = answer(&q, "tone", &trace(1), Some(&author("user:bea")));
    let mut bad_id = answer(&q, "tone", &trace(1), Some(&ana));
    bad_id.id = krusta_core::id::ScoreId::try_from("sc_wrong").expect("ScoreId");
    let fine = answer(&q, "tone", &trace(1), Some(&ana));
    for (batch, expected) in [
        (vec![fine.clone(), other_trace], ErrorCode::Internal),
        (vec![fine.clone(), other_author], ErrorCode::Internal),
        (vec![fine.clone(), bad_id], ErrorCode::InvalidInput),
        (vec![fine.clone(), fine.clone()], ErrorCode::InvalidInput),
    ] {
        assert_eq!(
            code(
                store
                    .submit_review(&t, &q.id, &trace(1), Some(&ana), &batch)
                    .await
            ),
            expected
        );
    }
    assert_eq!(
        ids(&review_scores(&store, &q).await),
        ids(&kept),
        "a refused review deletes and writes nothing"
    );
    // A refused review of trace 2, still waiting, leaves it waiting.
    let wrong = answer(&q, "tone", &trace(1), Some(&ana));
    assert_eq!(
        code(
            store
                .submit_review(&t, &q.id, &trace(2), Some(&ana), &[wrong])
                .await
        ),
        ErrorCode::Internal
    );
    assert_eq!(
        all_entries(&store, &q, None, 10).await,
        before,
        "nor marks the entry"
    );
}

async fn queues_never_cross_tenants(store: impl ScoreStore) {
    let a = tenant("queue-tenant-a");
    let b = tenant("queue-tenant-b");
    let q = queue(&a, "q", 1_000);
    put(&store, &q).await;
    store
        .add_to_queue(&a, &q.id, &entries([1]))
        .await
        .expect("add_to_queue");

    assert_eq!(store.get_queue(&b, &q.id).await.expect("get_queue"), None);
    assert_eq!(all_queues(&store, &b, 10).await, Vec::new());
    assert_eq!(
        code(store.add_to_queue(&b, &q.id, &entries([2])).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        code(store.assign(&b, &q.id, &trace(1), None).await),
        ErrorCode::NotFound
    );
    assert_eq!(
        code(
            store
                .list_queue_entries(&b, &q.id, None, &PageRequest::first(10))
                .await
        ),
        ErrorCode::NotFound
    );
    let mut in_b = q.clone();
    in_b.tenant_id = b.clone();
    let review = [answer(&in_b, "correct", &trace(1), None)];
    assert_eq!(
        code(
            store
                .submit_review(&b, &q.id, &trace(1), None, &review)
                .await
        ),
        ErrorCode::NotFound
    );
    // The same id in tenant B is another queue.
    put(&store, &in_b).await;
    assert_eq!(all_entries(&store, &in_b, None, 10).await, Vec::new());
    store.delete_queue(&b, &q.id).await.expect("delete_queue");
    assert_eq!(
        store.get_queue(&a, &q.id).await.expect("get_queue"),
        Some(q.clone()),
        "deleting in tenant B leaves tenant A's queue"
    );
    assert_eq!(all_entries(&store, &q, None, 10).await.len(), 1);
}
