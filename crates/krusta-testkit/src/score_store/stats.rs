//! Conformance checks for [`ScoreStore::score_stats`] (RFC 0017, "Score analytics"). A
//! backend that aggregates scores runs them through [`run_stats`], apart from
//! [`run_all`](super::run_all). Every answer must equal
//! [`aggregate_scores`](krusta_core::feedback::aggregate_scores) over the same records.

use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{
    ScoreAggregateQuery, ScoreDimension, ScoreMeasure, ScoreRecord, ScoreSource, aggregate_scores,
};
use krusta_core::id::{AnnotationQueueId, TenantId};
use krusta_core::observe::{AggregateResult, AggregateRow, GroupValue, NumericAgg, Percentile};
use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
use krusta_core::time::Timestamp;

use super::{author, filter, run_target, scorer, tenant};

/// The start of every range here: a whole second, far from the first milliseconds of
/// 1970 that the prune check deletes in every tenant.
const BASE: i64 = 1_700_000_000_000;

/// Runs every score aggregation check against stores from `make`.
pub async fn run_stats<S, F>(make: F)
where
    S: ScoreStore,
    F: Fn() -> S,
{
    stats_group_and_measure(make()).await;
    stats_dimensions_read_the_record(make()).await;
    stats_break_ties_by_group_and_truncate(make()).await;
    stats_split_into_buckets(make()).await;
    stats_keep_to_the_range_filter_and_tenant(make()).await;
}

/// One score for the checks: `value` by `name`, written `at` milliseconds after
/// [`BASE`], about its own run `n` so ids never collide.
struct Spec<'a> {
    name: &'a str,
    value: f64,
    at: i64,
    source: ScoreSource,
    label: Option<&'a str>,
    by: Option<&'a str>,
}

impl<'a> Spec<'a> {
    const fn new(name: &'a str, value: f64, at: i64) -> Self {
        Self {
            name,
            value,
            at,
            source: ScoreSource::Online,
            label: None,
            by: None,
        }
    }
}

/// Writes `specs` to `tenant` and returns the records.
async fn put(store: &impl ScoreStore, tenant: &TenantId, specs: Vec<Spec<'_>>) -> Vec<ScoreRecord> {
    let records: Vec<ScoreRecord> = specs
        .into_iter()
        .enumerate()
        .map(|(n, spec)| {
            let mut value = Score::new(
                scorer(spec.name),
                ScoreValue::try_from(spec.value).expect("ScoreValue::try_from"),
                ScoreDirection::HigherIsBetter,
                ScorerKind::Human,
            );
            value.label = spec.label.map(str::to_owned);
            ScoreRecord::new(
                tenant.clone(),
                run_target(&format!("run_{n}")),
                spec.source,
                value,
                spec.by.map(author),
                Timestamp(BASE + spec.at),
            )
            .expect("ScoreRecord::new")
        })
        .collect();
    store
        .put_scores(tenant, &records)
        .await
        .expect("put_scores");
    records
}

/// A query over `[BASE, BASE + span_ms)` grouped by `group_by`.
fn query(
    span_ms: i64,
    group_by: Vec<ScoreDimension>,
    measures: Vec<ScoreMeasure>,
) -> ScoreAggregateQuery {
    query_from(0, span_ms, group_by, measures)
}

/// A query over `[BASE + start_ms, BASE + start_ms + span_ms)` grouped by `group_by`.
fn query_from(
    start_ms: i64,
    span_ms: i64,
    group_by: Vec<ScoreDimension>,
    measures: Vec<ScoreMeasure>,
) -> ScoreAggregateQuery {
    let range = filter(|f| {
        f.from = Some(Timestamp(BASE + start_ms));
        f.to = Some(Timestamp(BASE + start_ms + span_ms));
    });
    ScoreAggregateQuery::new(range, measures)
        .and_then(|q| q.with_group_by(group_by))
        .expect("ScoreAggregateQuery")
}

fn text(value: &str) -> GroupValue {
    GroupValue::String(value.to_owned())
}

async fn stats(
    store: &impl ScoreStore,
    tenant: &TenantId,
    query: &ScoreAggregateQuery,
) -> AggregateResult {
    store.score_stats(tenant, query).await.expect("score_stats")
}

/// Asserts that `got` has the rows of `want`, with values equal up to rounding (SQL
/// backends may sum in another order).
fn assert_rows(got: &AggregateResult, want: &AggregateResult, what: &str) {
    assert_eq!(got.truncated, want.truncated, "{what}: truncated");
    let shape = |rows: &[AggregateRow]| -> Vec<(Option<i64>, Vec<Option<GroupValue>>)> {
        rows.iter()
            .map(|r| (r.bucket_start_ms, r.group.clone()))
            .collect()
    };
    assert_eq!(
        shape(&got.rows),
        shape(&want.rows),
        "{what}: buckets and groups"
    );
    for (g, w) in got.rows.iter().zip(&want.rows) {
        assert_eq!(
            g.values.len(),
            w.values.len(),
            "{what}: one value per measure"
        );
        for (gv, wv) in g.values.iter().zip(&w.values) {
            match (gv, wv) {
                (Some(gv), Some(wv)) => {
                    assert!((gv - wv).abs() < 1e-9, "{what}: {gv} is not {wv}");
                }
                _ => assert_eq!(gv, wv, "{what}: null values"),
            }
        }
    }
}

fn avg() -> ScoreMeasure {
    ScoreMeasure::Value {
        agg: NumericAgg::Avg,
    }
}

fn agg(agg: NumericAgg) -> ScoreMeasure {
    ScoreMeasure::Value { agg }
}

async fn stats_group_and_measure(store: impl ScoreStore) {
    let t = tenant("score-stats-measures");
    let records = put(
        &store,
        &t,
        vec![
            Spec::new("thumbs", 1.0, 10),
            Spec::new("thumbs", 0.0, 20),
            Spec::new("thumbs", 1.0, 30),
            Spec::new("stars", 0.25, 40),
        ],
    )
    .await;
    let q = query(
        1000,
        vec![ScoreDimension::Scorer],
        vec![
            ScoreMeasure::Count,
            avg(),
            agg(NumericAgg::Sum),
            agg(NumericAgg::Min),
            agg(NumericAgg::Max),
            agg(NumericAgg::Percentile {
                p: Percentile::try_from(50).expect("Percentile"),
            }),
        ],
    );
    let got = stats(&store, &t, &q).await;
    assert_rows(&got, &aggregate_scores(&records, &q), "measures");
    assert_eq!(got.rows.len(), 2);
    assert_eq!(
        got.rows[0].group,
        vec![Some(text("thumbs"))],
        "the larger count first"
    );
    assert_eq!(got.rows[0].values[0], Some(3.0));
    assert_eq!(
        got.rows[0].values[5],
        Some(1.0),
        "nearest-rank p50 of 0, 1, 1"
    );
    assert_eq!(got.rows[1].values[3], Some(0.25));
    assert!(!got.truncated);

    let total = query(1000, vec![], vec![ScoreMeasure::Count, avg()]);
    let got = stats(&store, &t, &total).await;
    assert_rows(&got, &aggregate_scores(&records, &total), "no dimension");
    assert_eq!(got.rows.len(), 1, "one row without dimensions");
    assert_eq!(got.rows[0].group, Vec::<Option<GroupValue>>::new());
}

async fn stats_dimensions_read_the_record(store: impl ScoreStore) {
    let t = tenant("score-stats-dimensions");
    let mut labelled = Spec::new("tone", 1.0, 10);
    labelled.source = ScoreSource::Feedback;
    labelled.label = Some("polite");
    labelled.by = Some("user:ana");
    let mut anonymous = Spec::new("tone", 0.0, 20);
    anonymous.source = ScoreSource::Feedback;
    let mut reviewed = Spec::new("tone", 0.5, 40);
    reviewed.source = ScoreSource::Annotation {
        queue_id: AnnotationQueueId::try_from("aq_stats").expect("AnnotationQueueId"),
    };
    reviewed.label = Some("polite");
    reviewed.by = Some("user:bo");
    let records = put(
        &store,
        &t,
        vec![labelled, anonymous, Spec::new("tone", 0.5, 30), reviewed],
    )
    .await;
    let q = query(
        1000,
        vec![
            ScoreDimension::Source,
            ScoreDimension::Label,
            ScoreDimension::Author,
        ],
        vec![ScoreMeasure::Count],
    );
    let got = stats(&store, &t, &q).await;
    assert_rows(&got, &aggregate_scores(&records, &q), "dimensions");
    let groups: Vec<_> = got.rows.iter().map(|r| r.group.clone()).collect();
    assert_eq!(
        groups,
        vec![
            vec![
                Some(text("annotation")),
                Some(text("polite")),
                Some(text("user:bo"))
            ],
            vec![
                Some(text("feedback")),
                Some(text("polite")),
                Some(text("user:ana"))
            ],
            vec![Some(text("feedback")), None, None],
            vec![Some(text("online")), None, None],
        ],
        "source wire names, labels and principal keys; null last among ties"
    );
}

async fn stats_break_ties_by_group_and_truncate(store: impl ScoreStore) {
    let t = tenant("score-stats-ties");
    let labelled = |label: Option<&'static str>, at| {
        let mut spec = Spec::new("tone", 1.0, at);
        spec.label = label;
        spec
    };
    let records = put(
        &store,
        &t,
        vec![
            labelled(Some("b"), 10),
            labelled(None, 20),
            labelled(Some("a b"), 30),
            labelled(Some("a"), 40),
            labelled(Some("B"), 50),
            labelled(Some("a c"), 60),
        ],
    )
    .await;
    let all = query(1000, vec![ScoreDimension::Label], vec![ScoreMeasure::Count]);
    let got = stats(&store, &t, &all).await;
    assert_rows(&got, &aggregate_scores(&records, &all), "ties");
    let order: Vec<_> = got.rows.iter().map(|r| r.group[0].clone()).collect();
    assert_eq!(
        order,
        vec![
            Some(text("B")),
            Some(text("a")),
            Some(text("a b")),
            Some(text("a c")),
            Some(text("b")),
            None
        ],
        "tied groups in bytewise order, null last"
    );

    // Ordered by key text, `["s:a b"]` and `["s:a c"]` come before `["s:a"]`: a backend
    // that cuts on it keeps the wrong groups.
    let top = all.clone().with_limit(Some(2)).expect("with_limit");
    let got = stats(&store, &t, &top).await;
    assert_rows(&got, &aggregate_scores(&records, &top), "limit");
    assert!(got.truncated, "more groups existed");
    assert_eq!(got.rows.len(), 2);
}

async fn stats_split_into_buckets(store: impl ScoreStore) {
    let t = tenant("score-stats-buckets");
    let records = put(
        &store,
        &t,
        vec![
            Spec::new("thumbs", 1.0, 200),
            Spec::new("thumbs", 1.0, 300),
            Spec::new("thumbs", 0.0, 900),
            Spec::new("stars", 1.0, 950),
            Spec::new("thumbs", 1.0, 2_100),
        ],
    )
    .await;
    // The range starts off the bucket grid: buckets align at multiples of `bucket_ms`
    // since the epoch, not at `from`, so the first one starts before `from`.
    let q = query_from(
        250,
        3_000,
        vec![ScoreDimension::Scorer],
        vec![ScoreMeasure::Count, avg()],
    )
    .with_bucket_ms(Some(1000))
    .expect("with_bucket_ms");
    let got = stats(&store, &t, &q).await;
    assert_rows(&got, &aggregate_scores(&records, &q), "buckets");
    let rows: Vec<_> = got
        .rows
        .iter()
        .map(|r| (r.bucket_start_ms, r.group[0].clone(), r.values[0]))
        .collect();
    assert_eq!(
        rows,
        vec![
            (Some(BASE), Some(text("thumbs")), Some(2.0)),
            (Some(BASE), Some(text("stars")), Some(1.0)),
            (Some(BASE + 2_000), Some(text("thumbs")), Some(1.0)),
        ],
        "aligned buckets, no row for an empty one"
    );
}

async fn stats_keep_to_the_range_filter_and_tenant(store: impl ScoreStore) {
    let t = tenant("score-stats-range");
    let other = tenant("score-stats-range-other");
    let records = put(
        &store,
        &t,
        vec![
            Spec::new("thumbs", 1.0, -1),
            Spec::new("thumbs", 1.0, 0),
            Spec::new("thumbs", 1.0, 999),
            Spec::new("thumbs", 1.0, 1_000),
            Spec::new("stars", 1.0, 500),
        ],
    )
    .await;
    put(&store, &other, vec![Spec::new("thumbs", 1.0, 10)]).await;
    let mut only_thumbs = filter(|f| {
        f.from = Some(Timestamp(BASE));
        f.to = Some(Timestamp(BASE + 1_000));
    });
    only_thumbs.scorer = Some(scorer("thumbs"));
    let q = ScoreAggregateQuery::new(only_thumbs, vec![ScoreMeasure::Count])
        .expect("ScoreAggregateQuery");
    let got = stats(&store, &t, &q).await;
    assert_rows(&got, &aggregate_scores(&records, &q), "range");
    assert_eq!(got.rows.len(), 1, "one group without dimensions");
    assert_eq!(
        got.rows[0].values,
        vec![Some(2.0)],
        "`from` is in, `to` is out, the filter and the tenant apply"
    );

    let empty = tenant("score-stats-empty");
    let got = stats(&store, &empty, &q).await;
    assert!(got.rows.is_empty() && !got.truncated, "no scores, no rows");
}
