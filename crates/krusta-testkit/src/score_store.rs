//! Conformance suite for [`ScoreStore`] (RFC 0017).
//!
//! Every check works in its own tenants (see [`unique_name`](crate::unique_name)), so the
//! suite passes on a shared, non-empty store. Only the prune check reaches across tenants:
//! it uses `created_at` values from the first milliseconds of 1970, which no other check
//! writes, and holds when other runs of the suite prune at the same time.

#![expect(
    clippy::cognitive_complexity,
    reason = "each check is a flat list of assertions; splitting them hides the scenario"
)]

use krusta_core::ErrorCode;
use krusta_core::Result;
use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{
    MAX_SCORE_BATCH, ScoreFilter, ScoreRecord, ScoreSource, ScoreSourceKind, ScoreTarget,
};
use krusta_core::id::{
    AnnotationQueueId, DatasetItemId, ExperimentId, RunId, ScoreId, ScorerName, TenantId,
};
use krusta_core::page::PageRequest;
use krusta_core::principal::PrincipalKey;
use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
use krusta_core::time::Timestamp;
use krusta_core::trace::{SpanId, TraceId};
use serde_json::json;

mod queues;
mod stats;

pub use queues::run_queues;
pub use stats::run_stats;

/// Runs every check against stores from `make`.
pub async fn run_all<S, F>(make: F)
where
    S: ScoreStore,
    F: Fn() -> S,
{
    scores_round_trip(make()).await;
    tenants_never_cross(make()).await;
    writes_replace_by_id(make()).await;
    broken_batches_write_nothing(make()).await;
    failed_batches_keep_stored_scores(make()).await;
    list_scores_pages_newest_first(make()).await;
    list_scores_filters(make()).await;
    replace_needs_a_stored_score(make()).await;
    deletes_are_scoped_and_idempotent(make()).await;
    prune_deletes_the_oldest(make()).await;
}

fn tenant(check: &str) -> TenantId {
    TenantId::try_from(crate::unique_name(check)).expect("TenantId::try_from")
}

fn scorer(name: &str) -> ScorerName {
    ScorerName::try_from(name).expect("ScorerName::try_from")
}

fn run(id: &str) -> RunId {
    RunId::try_from(id).expect("RunId::try_from")
}

fn experiment(id: &str) -> ExperimentId {
    ExperimentId::try_from(id).expect("ExperimentId::try_from")
}

fn item(id: &str) -> DatasetItemId {
    DatasetItemId::try_from(id).expect("DatasetItemId::try_from")
}

fn author(key: &str) -> PrincipalKey {
    PrincipalKey::try_from(key).expect("PrincipalKey::try_from")
}

fn item_target(exp: &str, id: &str) -> ScoreTarget {
    ScoreTarget::ExperimentItem {
        experiment_id: experiment(exp),
        item_id: item(id),
        trace_id: None,
        run_id: None,
    }
}

fn run_target(id: &str) -> ScoreTarget {
    ScoreTarget::Run { run_id: run(id) }
}

/// A score of 0.5 by `name` from `source` about `target`, written at `at`.
fn record(
    tenant: &TenantId,
    source: ScoreSource,
    name: &str,
    target: ScoreTarget,
    by: Option<PrincipalKey>,
    at: i64,
) -> ScoreRecord {
    let score = Score::new(
        scorer(name),
        ScoreValue::try_from(0.5).expect("ScoreValue::try_from"),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
    );
    ScoreRecord::new(tenant.clone(), target, source, score, by, Timestamp(at))
        .expect("ScoreRecord::new")
}

/// The score `id` of `tenant`.
async fn get(store: &impl ScoreStore, tenant: &TenantId, id: &ScoreId) -> Option<ScoreRecord> {
    store.get_score(tenant, id).await.expect("get_score")
}

/// Every record of `filter` in `tenant`, through pages of `limit`.
async fn list_all(
    store: &impl ScoreStore,
    tenant: &TenantId,
    filter: &ScoreFilter,
    limit: u32,
) -> Vec<ScoreRecord> {
    let mut all = Vec::new();
    let mut page = PageRequest::first(limit);
    loop {
        let got = store
            .list_scores(tenant, filter, &page)
            .await
            .expect("list_scores");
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

/// A filter with the fields `set` sets (`ScoreFilter` is `#[non_exhaustive]`).
fn filter(set: impl FnOnce(&mut ScoreFilter)) -> ScoreFilter {
    let mut filter = ScoreFilter::default();
    set(&mut filter);
    filter
}

fn code(result: Result<impl std::fmt::Debug>) -> ErrorCode {
    result.expect_err("expected an error").code()
}

async fn scores_round_trip(store: impl ScoreStore) {
    let t = tenant("score-round-trip");
    let mut full = record(
        &t,
        ScoreSource::Annotation {
            queue_id: AnnotationQueueId::try_from("aq_1").expect("AnnotationQueueId"),
        },
        "correct",
        ScoreTarget::Trace {
            trace_id: TraceId::from_u128(7),
            span_id: Some(SpanId::from_u64(8)),
            run_id: Some(run("run_1")),
        },
        Some(author("user:ana")),
        1_000,
    )
    .with_comment("Cites the old policy.")
    .with_metadata(
        json!({"app": "support"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
    );
    full.score.label = Some("wrong".into());
    full.score.reason = Some("Outdated.".into());
    full.updated_at = Timestamp(2_000);
    store
        .put_scores(&t, std::slice::from_ref(&full))
        .await
        .expect("put_scores");
    assert_eq!(
        get(&store, &t, &full.id).await,
        Some(full.clone()),
        "every field round-trips"
    );
    store
        .put_scores(&t, &[])
        .await
        .expect("an empty write is Ok");
    let other = ScoreId::try_from("sc_absent").expect("ScoreId");
    assert_eq!(get(&store, &t, &other).await, None);
}

async fn tenants_never_cross(store: impl ScoreStore) {
    let a = tenant("score-tenant-a");
    let b = tenant("score-tenant-b");
    let in_a = record(
        &a,
        ScoreSource::Online,
        "relevance",
        run_target("run_1"),
        None,
        1_000,
    );
    let mut in_b = record(
        &b,
        ScoreSource::Online,
        "relevance",
        run_target("run_1"),
        None,
        1_000,
    );
    in_b.score.value = ScoreValue::ONE;
    assert_eq!(
        in_a.id, in_b.id,
        "the same identity has the same id in both tenants"
    );
    store
        .put_scores(&a, std::slice::from_ref(&in_a))
        .await
        .expect("put a");
    store
        .put_scores(&b, std::slice::from_ref(&in_b))
        .await
        .expect("put b");
    assert_eq!(get(&store, &a, &in_a.id).await, Some(in_a.clone()));
    assert_eq!(get(&store, &b, &in_b.id).await, Some(in_b.clone()));
    assert_eq!(
        list_all(&store, &a, &ScoreFilter::default(), 10).await,
        std::slice::from_ref(&in_a)
    );

    store.delete_score(&b, &in_b.id).await.expect("delete in b");
    assert_eq!(
        get(&store, &a, &in_a.id).await,
        Some(in_a.clone()),
        "a keeps its score"
    );
    assert_eq!(get(&store, &b, &in_b.id).await, None);

    let mut moved = in_a.clone();
    moved.tenant_id = b.clone();
    assert_eq!(
        code(store.put_scores(&a, &[moved]).await),
        ErrorCode::Internal,
        "a record of another tenant is the caller's bug"
    );
}

async fn writes_replace_by_id(store: impl ScoreStore) {
    let t = tenant("score-replace");
    let first = record(
        &t,
        ScoreSource::Feedback,
        "thumbs",
        run_target("run_1"),
        Some(author("user:ana")),
        1_000,
    );
    store
        .put_scores(&t, std::slice::from_ref(&first))
        .await
        .expect("put");
    let mut again = record(
        &t,
        ScoreSource::Feedback,
        "thumbs",
        run_target("run_1"),
        Some(author("user:ana")),
        5_000,
    );
    again.score.value = ScoreValue::ZERO;
    again.updated_at = Timestamp(6_000);
    assert_eq!(first.id, again.id);
    store
        .put_scores(&t, std::slice::from_ref(&again))
        .await
        .expect("put again");
    let stored = get(&store, &t, &first.id).await.expect("stored");
    assert_eq!(stored.created_at, Timestamp(1_000), "created_at stays");
    assert_eq!(stored.updated_at, Timestamp(6_000));
    assert_eq!(stored.score.value, ScoreValue::ZERO, "the new value wins");
    assert_eq!(
        list_all(&store, &t, &ScoreFilter::default(), 10)
            .await
            .len(),
        1
    );
}

async fn broken_batches_write_nothing(store: impl ScoreStore) {
    let t = tenant("score-broken");
    let good = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_1"),
        None,
        1_000,
    );

    let mut wrong_id = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_2"),
        None,
        1_000,
    );
    wrong_id.id = ScoreId::try_from("sc_forged").expect("ScoreId");
    assert_eq!(
        code(store.put_scores(&t, &[good.clone(), wrong_id]).await),
        ErrorCode::InvalidInput,
        "an id that is not score_id of the record"
    );

    let mut long = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_3"),
        None,
        1_000,
    );
    long.comment = Some("x".repeat(krusta_core::feedback::MAX_TEXT_CHARS + 1));
    assert_eq!(
        code(store.put_scores(&t, &[good.clone(), long]).await),
        ErrorCode::InvalidInput
    );

    assert_eq!(
        code(store.put_scores(&t, &[good.clone(), good.clone()]).await),
        ErrorCode::InvalidInput,
        "an id twice in one write"
    );

    let too_many: Vec<ScoreRecord> = (0..=MAX_SCORE_BATCH)
        .map(|i| {
            record(
                &t,
                ScoreSource::Online,
                "relevance",
                run_target(&format!("run_{i}")),
                None,
                1_000,
            )
        })
        .collect();
    assert_eq!(
        code(store.put_scores(&t, &too_many).await),
        ErrorCode::InvalidInput
    );

    let mut moved = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_4"),
        None,
        1_000,
    );
    moved.tenant_id = tenant("score-broken-other");
    assert_eq!(
        code(store.put_scores(&t, &[good.clone(), moved]).await),
        ErrorCode::Internal
    );

    assert_eq!(get(&store, &t, &good.id).await, None, "nothing was written");

    assert_eq!(
        list_all(&store, &t, &ScoreFilter::default(), 10).await,
        Vec::<ScoreRecord>::new()
    );
}

async fn failed_batches_keep_stored_scores(store: impl ScoreStore) {
    let t = tenant("score-broken-keep");
    let good = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_1"),
        None,
        1_000,
    );
    store
        .put_scores(&t, std::slice::from_ref(&good))
        .await
        .expect("put good");
    let mut changed = good.clone();
    changed.score.value = ScoreValue::ONE;
    let mut forged = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_5"),
        None,
        1_000,
    );
    forged.id = ScoreId::try_from("sc_forged").expect("ScoreId");
    assert_eq!(
        code(store.put_scores(&t, &[changed, forged]).await),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        get(&store, &t, &good.id).await,
        Some(good.clone()),
        "unchanged"
    );
}

async fn list_scores_pages_newest_first(store: impl ScoreStore) {
    let t = tenant("score-pages");
    // Two pairs share a `created_at`, so ties are broken by id.
    let records: Vec<ScoreRecord> = [1_000, 3_000, 3_000, 2_000, 4_000, 4_000, 5_000]
        .into_iter()
        .enumerate()
        .map(|(i, at)| {
            record(
                &t,
                ScoreSource::Online,
                "relevance",
                run_target(&format!("run_{i}")),
                None,
                at,
            )
        })
        .collect();
    store.put_scores(&t, &records).await.expect("put_scores");
    let mut expected = records.clone();
    expected.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    for limit in [1, 2, 3, 100] {
        assert_eq!(
            list_all(&store, &t, &ScoreFilter::default(), limit).await,
            expected,
            "limit {limit}"
        );
    }

    // A cursor survives a write between two pages: the new, newer record is not listed.
    let first = store
        .list_scores(&t, &ScoreFilter::default(), &PageRequest::first(3))
        .await
        .expect("first page");
    let newer = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_new"),
        None,
        9_000,
    );
    store.put_scores(&t, &[newer]).await.expect("put newer");
    let mut page = PageRequest::first(100);
    page.cursor = first.next_cursor.clone();
    let rest = store
        .list_scores(&t, &ScoreFilter::default(), &page)
        .await
        .expect("rest");
    let mut seen = first.items;
    seen.extend(rest.items);
    assert_eq!(seen, expected);

    for bad in ["nope", "12", "x:sc_1", "12:not an id"] {
        let mut page = PageRequest::first(10);
        page.cursor = Some(bad.to_owned());
        assert_eq!(
            code(store.list_scores(&t, &ScoreFilter::default(), &page).await),
            ErrorCode::InvalidInput,
            "cursor {bad:?}"
        );
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "a flat scenario: rustfmt spreads each record over several lines"
)]
async fn list_scores_filters(store: impl ScoreStore) {
    let t = tenant("score-filters");
    let trace = TraceId::from_u128(42);
    let queue = AnnotationQueueId::try_from("aq_review").expect("AnnotationQueueId");
    let on_trace = record(
        &t,
        ScoreSource::Feedback,
        "thumbs",
        ScoreTarget::Trace {
            trace_id: trace.clone(),
            span_id: None,
            run_id: Some(run("run_a")),
        },
        Some(author("user:ana")),
        1_000,
    );
    let on_run = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_a"),
        None,
        2_000,
    );
    let on_item = record(
        &t,
        ScoreSource::Experiment,
        "exact",
        ScoreTarget::ExperimentItem {
            experiment_id: experiment("exp_1"),
            item_id: item("dsi_1"),
            trace_id: Some(trace.clone()),
            run_id: Some(run("run_b")),
        },
        None,
        3_000,
    );
    let reviewed = record(
        &t,
        ScoreSource::Annotation {
            queue_id: queue.clone(),
        },
        "correct",
        ScoreTarget::Trace {
            trace_id: TraceId::from_u128(43),
            span_id: None,
            run_id: None,
        },
        Some(author("user:bia")),
        4_000,
    );
    let all = [
        on_trace.clone(),
        on_run.clone(),
        on_item.clone(),
        reviewed.clone(),
    ];
    store.put_scores(&t, &all).await.expect("put_scores");

    let ids = |records: Vec<ScoreRecord>| -> Vec<ScoreId> {
        let mut ids: Vec<ScoreId> = records.into_iter().map(|r| r.id).collect();
        ids.sort();
        ids
    };
    let expect = |records: &[&ScoreRecord]| -> Vec<ScoreId> {
        let mut ids: Vec<ScoreId> = records.iter().map(|r| r.id.clone()).collect();
        ids.sort();
        ids
    };
    let cases = [
        (
            filter(|f| {
                f.scorer = Some(scorer("thumbs"));
            }),
            expect(&[&on_trace]),
        ),
        (
            filter(|f| {
                f.source = Some(ScoreSourceKind::Annotation);
            }),
            expect(&[&reviewed]),
        ),
        (
            filter(|f| {
                f.trace_id = Some(trace);
            }),
            expect(&[&on_trace, &on_item]),
        ),
        (
            filter(|f| {
                f.run_id = Some(run("run_a"));
            }),
            expect(&[&on_trace, &on_run]),
        ),
        (
            filter(|f| {
                f.run_id = Some(run("run_b"));
            }),
            expect(&[&on_item]),
        ),
        (
            filter(|f| {
                f.experiment_id = Some(experiment("exp_1"));
            }),
            expect(&[&on_item]),
        ),
        (
            filter(|f| {
                f.queue_id = Some(queue);
            }),
            expect(&[&reviewed]),
        ),
        (
            filter(|f| {
                f.author = Some(author("user:ana"));
            }),
            expect(&[&on_trace]),
        ),
        (
            filter(|f| {
                f.from = Some(Timestamp(2_000));
                f.to = Some(Timestamp(4_000));
            }),
            expect(&[&on_run, &on_item]),
        ),
    ];
    for (filter, expected) in cases {
        // Every backend must agree with `ScoreFilter::matches`, the reference.
        let reference: Vec<&ScoreRecord> = all.iter().filter(|r| filter.matches(r)).collect();
        assert_eq!(expect(&reference), expected, "{filter:?}");
        assert_eq!(
            ids(list_all(&store, &t, &filter, 1).await),
            expected,
            "{filter:?}"
        );
    }

    let backwards = filter(|f| {
        f.from = Some(Timestamp(5));
        f.to = Some(Timestamp(5));
    });
    assert_eq!(
        code(
            store
                .list_scores(&t, &backwards, &PageRequest::first(10))
                .await
        ),
        ErrorCode::InvalidInput
    );
}

async fn replace_needs_a_stored_score(store: impl ScoreStore) {
    let a = tenant("score-replace-one-a");
    let b = tenant("score-replace-one-b");
    let relevance = record(
        &a,
        ScoreSource::Online,
        "relevance",
        run_target("run_1"),
        None,
        1_000,
    );
    assert_eq!(
        code(store.replace_score(&relevance).await),
        ErrorCode::NotFound
    );

    store
        .put_scores(&a, std::slice::from_ref(&relevance))
        .await
        .expect("put");
    let mut elsewhere = relevance.clone();
    elsewhere.tenant_id = b.clone();
    assert_eq!(
        code(store.replace_score(&elsewhere).await),
        ErrorCode::NotFound,
        "the same id in another tenant is another score"
    );

    let mut changed = relevance.clone();
    changed.created_at = Timestamp(9_000);
    changed.updated_at = Timestamp(9_000);
    changed.score.value = ScoreValue::ONE;
    store.replace_score(&changed).await.expect("replace_score");
    let stored = get(&store, &a, &relevance.id).await.expect("stored");
    assert_eq!(stored.created_at, Timestamp(1_000), "created_at stays");
    assert_eq!(stored.updated_at, Timestamp(9_000));
    assert_eq!(stored.score.value, ScoreValue::ONE);

    let mut forged = changed;
    forged.id = ScoreId::try_from("sc_forged").expect("ScoreId");
    assert_eq!(
        code(store.replace_score(&forged).await),
        ErrorCode::InvalidInput
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "a flat scenario: rustfmt spreads each record over several lines"
)]
async fn deletes_are_scoped_and_idempotent(store: impl ScoreStore) {
    let t = tenant("score-deletes");
    let other = tenant("score-deletes-other");
    let one_a = record(
        &t,
        ScoreSource::Experiment,
        "exact",
        item_target("exp_1", "dsi_a"),
        None,
        1_000,
    );
    let one_b = record(
        &t,
        ScoreSource::Experiment,
        "exact",
        item_target("exp_1", "dsi_b"),
        None,
        1_000,
    );
    let two_a = record(
        &t,
        ScoreSource::Experiment,
        "exact",
        item_target("exp_2", "dsi_a"),
        None,
        1_000,
    );
    let three_a = record(
        &t,
        ScoreSource::Experiment,
        "exact",
        item_target("exp_3", "dsi_a"),
        None,
        1_000,
    );
    let online = record(
        &t,
        ScoreSource::Online,
        "relevance",
        run_target("run_1"),
        None,
        1_000,
    );
    let elsewhere = record(
        &other,
        ScoreSource::Experiment,
        "exact",
        item_target("exp_1", "dsi_a"),
        None,
        1_000,
    );
    store
        .put_scores(
            &t,
            &[
                one_a.clone(),
                one_b.clone(),
                two_a.clone(),
                three_a.clone(),
                online.clone(),
            ],
        )
        .await
        .expect("put");
    store
        .put_scores(&other, std::slice::from_ref(&elsewhere))
        .await
        .expect("put other");

    store
        .delete_item_scores(
            &t,
            &[experiment("exp_1"), experiment("exp_2")],
            &item("dsi_a"),
        )
        .await
        .expect("delete_item_scores");
    assert_eq!(get(&store, &t, &one_a.id).await, None);
    assert_eq!(get(&store, &t, &two_a.id).await, None);
    assert!(
        get(&store, &t, &one_b.id).await.is_some(),
        "another item stays"
    );
    assert!(
        get(&store, &t, &three_a.id).await.is_some(),
        "another experiment stays"
    );
    assert!(
        get(&store, &other, &elsewhere.id).await.is_some(),
        "another tenant stays"
    );

    store
        .delete_experiment_scores(&t, &experiment("exp_1"))
        .await
        .expect("delete_experiment_scores");
    assert_eq!(get(&store, &t, &one_b.id).await, None);
    assert!(get(&store, &t, &three_a.id).await.is_some());
    assert!(
        get(&store, &t, &online.id).await.is_some(),
        "scores of no experiment stay"
    );
    assert!(get(&store, &other, &elsewhere.id).await.is_some());

    // Idempotent: deleting what is gone is Ok.
    store
        .delete_experiment_scores(&t, &experiment("exp_1"))
        .await
        .expect("again");
    store
        .delete_item_scores(&t, &[experiment("exp_1")], &item("dsi_a"))
        .await
        .expect("again");
    store
        .delete_item_scores(&t, &[], &item("dsi_a"))
        .await
        .expect("no experiments");
    store
        .delete_score(&t, &online.id)
        .await
        .expect("delete_score");
    store
        .delete_score(&t, &online.id)
        .await
        .expect("delete_score again");
    assert_eq!(get(&store, &t, &online.id).await, None);

    let too_many: Vec<ExperimentId> = (0..=MAX_SCORE_BATCH)
        .map(|i| experiment(&format!("exp_{i}")))
        .collect();
    assert_eq!(
        code(
            store
                .delete_item_scores(&t, &too_many, &item("dsi_a"))
                .await
        ),
        ErrorCode::InvalidInput
    );
}

async fn prune_deletes_the_oldest(store: impl ScoreStore) {
    let t = tenant("score-prune");
    let at = |ms: i64| {
        record(
            &t,
            ScoreSource::Online,
            "relevance",
            run_target(&format!("run_{ms}")),
            None,
            ms,
        )
    };
    let (first, second, kept) = (at(1), at(2), at(3));
    store
        .put_scores(&t, &[first.clone(), second.clone(), kept.clone()])
        .await
        .expect("put");
    // Other runs of this suite on the same store may hold records at 1 and 2 too, so
    // the counts are bounds, and records go oldest first across every tenant.
    match store.prune_scores(Timestamp(3), 1).await {
        Err(err) if err.code() == ErrorCode::Unsupported => return,
        result => assert!(result.expect("prune_scores") <= 1, "at most `limit`"),
    }
    // Oldest first, whoever prunes: the record at 2 never goes while the one at 1 stays.
    // `second` is read before `first`, so a concurrent prune between the reads cannot
    // fake a violation.
    // Checked before each prune, so the state the first prune left is checked too.
    for _ in 0..1000 {
        let second_gone = get(&store, &t, &second.id).await.is_none();
        let first_gone = get(&store, &t, &first.id).await.is_none();
        assert!(
            !second_gone || first_gone,
            "oldest first: the record at 2 went before the one at 1"
        );
        if first_gone {
            break;
        }
        store
            .prune_scores(Timestamp(3), 1)
            .await
            .expect("prune_scores");
    }
    assert_eq!(get(&store, &t, &first.id).await, None);
    for _ in 0..1000 {
        if store
            .prune_scores(Timestamp(3), 1000)
            .await
            .expect("prune again")
            < 1000
        {
            break;
        }
    }
    assert_eq!(get(&store, &t, &second.id).await, None);
    assert_eq!(
        get(&store, &t, &kept.id).await,
        Some(kept),
        "not before `before`"
    );

    for limit in [0, 1001] {
        assert_eq!(
            code(store.prune_scores(Timestamp(3), limit).await),
            ErrorCode::InvalidInput
        );
    }
}
