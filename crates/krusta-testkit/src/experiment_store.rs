//! Conformance suite for [`ExperimentStore`] (RFC 0017).
//!
//! Every check works in its own tenants (see [`unique_name`](crate::unique_name)) and
//! deletes the experiments it created, so the suite passes on a shared, non-empty store.
//! Only `list_lapsed_experiments` reaches across tenants: its check reads only its own
//! tenants' entries, which it lists with the largest limit, so the store must hold fewer
//! than [`MAX_EXPERIMENT_BATCH`] lapsed experiments from elsewhere (recovery fails them in
//! a real deployment).
//!
//! The lease checks run only when `claim_experiment` is supported; otherwise they check
//! that the other two lease methods answer `unsupported` too. The comparison checks run
//! only when `compare_experiments` is supported. Checks that wait for a lease
//! to expire use a 100 ms TTL and wait 350 ms, through the `wait` the caller passes.

#![expect(
    clippy::cognitive_complexity,
    reason = "each check is a flat list of assertions; splitting them hides the scenario"
)]

use std::time::Duration;

use futures_util::stream::{self, StreamExt};

use krusta_core::ErrorCode;
use krusta_core::Result;
use krusta_core::claim::ClaimTtl;
use krusta_core::connector::ExperimentStore;
use krusta_core::dataset::{DatasetVersion, MAX_PURGED_TRACE_IDS};
use krusta_core::experiment::{
    CreateExperimentRequest, Experiment, ExperimentClaimOutcome, ExperimentError, ExperimentStatus,
    ExperimentSummary, ExperimentTarget, ItemResult, ItemStatus, MAX_EXPERIMENT_BATCH,
};
use krusta_core::id::{
    AgentId, DatasetId, DatasetItemId, ExperimentId, ScorerName, TenantId, WorkerId,
};
use krusta_core::page::{MAX_PAGE_BYTES, PageRequest};
use krusta_core::score::{Score, ScoreDirection, ScoreResult, ScoreValue, ScorerKind};
use krusta_core::time::Timestamp;
use krusta_core::trace::TraceId;

/// The lease TTL of checks that wait for expiry.
const SHORT: Duration = Duration::from_millis(100);
/// How long those checks wait: well past [`SHORT`].
const PAST_SHORT: Duration = Duration::from_millis(350);

/// Runs every check against stores from `make` (fresh or shared). `wait` must sleep for
/// the given duration, for example `tokio::time::sleep`.
pub async fn run_all<S, F, W, Fut>(make: F, wait: W)
where
    S: ExperimentStore,
    F: Fn() -> S,
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    experiments_round_trip(make()).await;
    transitions_are_conditional(make()).await;
    summaries_need_a_running_experiment(make()).await;
    cancel_sets_the_flag(make()).await;
    list_experiments_pages_newest_first(make()).await;
    results_get_increasing_seqs(make()).await;
    concurrent_results_get_distinct_seqs(make()).await;
    results_need_a_live_experiment(make()).await;
    list_item_results_pages_by_item(make()).await;
    large_results_page_by_bytes(make()).await;
    an_oversized_result_pages_alone(make()).await;
    item_results_since_reads_by_seq(make()).await;
    delete_removes_results(make()).await;
    purge_keeps_trace_ids_in_a_tombstone(make()).await;
    purged_trace_ids_stop_at_the_cap(make()).await;
    leases_are_all_or_nothing(make(), &wait).await;
    lapsed_experiments_span_tenants(make(), &wait).await;
    lapsed_limits_are_checked(make()).await;
    comparisons_read_every_result(make()).await;
    comparisons_check_their_experiments(make()).await;
}

fn tenant(check: &str) -> TenantId {
    TenantId::try_from(crate::unique_name(check)).expect("TenantId::try_from")
}

fn dataset(id: &str) -> DatasetId {
    DatasetId::try_from(id).expect("DatasetId::try_from")
}

fn item(id: &str) -> DatasetItemId {
    DatasetItemId::try_from(id).expect("DatasetItemId::try_from")
}

fn worker(id: &str) -> WorkerId {
    WorkerId::try_from(id).expect("WorkerId::try_from")
}

fn experiment_id(id: &str) -> ExperimentId {
    ExperimentId::try_from(id).expect("ExperimentId::try_from")
}

/// A `pending` experiment `id` of `tenant` on `dataset`, created at `created_at`.
fn experiment(tenant: &TenantId, id: &str, dataset_id: &str, created_at: i64) -> Experiment {
    let request = CreateExperimentRequest::new(
        "suite",
        dataset(dataset_id),
        ExperimentTarget::agent(AgentId::try_from("suite").expect("AgentId::try_from")),
        vec![ScorerName::try_from("exact_match").expect("ScorerName::try_from")],
    );
    let mut experiment = Experiment::from_request(
        tenant.clone(),
        experiment_id(id),
        request,
        DatasetVersion::FIRST,
    );
    experiment.created_at = Timestamp(created_at);
    experiment
}

/// A completed result of `item_id` in `experiment`, with `trace` as its run trace.
fn result(experiment: &str, item_id: &str, trace: Option<u128>) -> ItemResult {
    let mut result = ItemResult::new(
        experiment_id(experiment),
        item(item_id),
        DatasetVersion::FIRST,
        ItemStatus::Completed,
    );
    result.trace_id = trace.map(TraceId::from_u128);
    result
}

/// Creates `experiment` and moves it to `running`.
async fn create_running(store: &impl ExperimentStore, experiment: &Experiment) {
    store
        .create_experiment(experiment)
        .await
        .expect("create_experiment");
    let moved = store
        .transition_experiment(
            &experiment.tenant_id,
            &experiment.id,
            ExperimentStatus::Pending,
            ExperimentStatus::Running,
            None,
        )
        .await
        .expect("transition_experiment");
    assert!(moved, "pending to running");
}

async fn get(store: &impl ExperimentStore, tenant: &TenantId, id: &str) -> Option<Experiment> {
    store
        .get_experiment(tenant, &experiment_id(id))
        .await
        .expect("get_experiment")
}

/// Deletes every experiment of `tenants`, so a shared store does not fill with lapsed
/// experiments that would crowd out the lapse check's own.
async fn clean_up(store: &impl ExperimentStore, tenants: &[&TenantId]) {
    for tenant in tenants {
        for round in 0.. {
            assert!(
                round < 100,
                "delete_experiment left experiments of {tenant}"
            );
            let listed = store
                .list_experiments(tenant, None, &PageRequest::first(100))
                .await
                .expect("list_experiments");
            if listed.items.is_empty() {
                break;
            }
            for experiment in listed.items {
                store
                    .delete_experiment(tenant, &experiment.id)
                    .await
                    .expect("delete_experiment");
            }
        }
    }
}

fn code<T>(result: Result<T>) -> Option<ErrorCode> {
    result.err().map(|err| err.code())
}

fn stopped() -> ExperimentError {
    ExperimentError::new(ErrorCode::Timeout, "server stopped")
}

async fn experiments_round_trip(store: impl ExperimentStore) {
    let a = tenant("experiment-round-trip-a");
    let b = tenant("experiment-round-trip-b");
    let stored = experiment(&a, "exp_1", "ds_1", 1_000);
    store.create_experiment(&stored).await.expect("create");
    assert_eq!(get(&store, &a, "exp_1").await, Some(stored.clone()));
    assert_eq!(get(&store, &a, "exp_missing").await, None);
    assert_eq!(get(&store, &b, "exp_1").await, None, "tenants never cross");

    let again = store.create_experiment(&stored).await;
    assert_eq!(code(again), Some(ErrorCode::Conflict), "an existing id");

    let other = experiment(&b, "exp_1", "ds_2", 2_000);
    store
        .create_experiment(&other)
        .await
        .expect("the same id in another tenant");
    assert_eq!(get(&store, &b, "exp_1").await, Some(other));
    assert_eq!(get(&store, &a, "exp_1").await, Some(stored));
    clean_up(&store, &[&a, &b]).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "a flat scenario: rustfmt spreads each call over several lines"
)]
async fn transitions_are_conditional(store: impl ExperimentStore) {
    let a = tenant("experiment-transitions-a");
    let b = tenant("experiment-transitions-b");
    let id = experiment_id("exp_1");
    store
        .create_experiment(&experiment(&a, "exp_1", "ds_1", 1_000))
        .await
        .expect("create");

    let invalid = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Pending,
            ExperimentStatus::Completed,
            None,
        )
        .await;
    assert_eq!(
        code(invalid),
        Some(ErrorCode::InvalidInput),
        "pending to completed"
    );
    let no_error = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Pending,
            ExperimentStatus::Failed,
            None,
        )
        .await;
    assert_eq!(
        code(no_error),
        Some(ErrorCode::InvalidInput),
        "failed without an error"
    );

    for (tenant, id, from) in [
        (&a, &id, ExperimentStatus::Running),
        (&b, &id, ExperimentStatus::Pending),
        (&a, &experiment_id("exp_missing"), ExperimentStatus::Pending),
    ] {
        let moved = store
            .transition_experiment(tenant, id, from, ExperimentStatus::Cancelled, None)
            .await
            .expect("transition");
        assert!(!moved, "{from:?} in {tenant} for {id}");
    }
    let unchanged = get(&store, &a, "exp_1").await.expect("stored");
    assert_eq!(unchanged.status, ExperimentStatus::Pending);
    assert_eq!(unchanged.started_at, None);

    let moved = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Pending,
            ExperimentStatus::Running,
            None,
        )
        .await
        .expect("to running");
    assert!(moved);
    let running = get(&store, &a, "exp_1").await.expect("stored");
    assert_eq!(running.status, ExperimentStatus::Running);
    assert!(running.started_at.is_some(), "started_at is set");
    assert_eq!(running.finished_at, None);

    let error = stopped();
    let moved = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Running,
            ExperimentStatus::Failed,
            Some(&error),
        )
        .await
        .expect("to failed");
    assert!(moved);
    let failed = get(&store, &a, "exp_1").await.expect("stored");
    assert_eq!(failed.status, ExperimentStatus::Failed);
    assert_eq!(failed.error, Some(error));
    assert!(failed.finished_at.is_some(), "finished_at is set");
    assert_eq!(failed.started_at, running.started_at);

    let moved = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Running,
            ExperimentStatus::Completed,
            None,
        )
        .await
        .expect("a second writer");
    assert!(!moved, "a terminal experiment never moves again");
    assert_eq!(get(&store, &a, "exp_1").await, Some(failed));

    let cancelled = experiment_id("exp_2");
    store
        .create_experiment(&experiment(&a, "exp_2", "ds_1", 1_000))
        .await
        .expect("create");
    let moved = store
        .transition_experiment(
            &a,
            &cancelled,
            ExperimentStatus::Pending,
            ExperimentStatus::Cancelled,
            Some(&stopped()),
        )
        .await
        .expect("to cancelled");
    assert!(moved);
    let cancelled = get(&store, &a, "exp_2").await.expect("stored");
    assert_eq!(cancelled.error, None, "an error only goes with `failed`");
    assert!(cancelled.finished_at.is_some(), "finished_at is set");
    assert_eq!(cancelled.started_at, None);
    clean_up(&store, &[&a]).await;
}

async fn summaries_need_a_running_experiment(store: impl ExperimentStore) {
    let a = tenant("experiment-summaries");
    let id = experiment_id("exp_1");
    store
        .create_experiment(&experiment(&a, "exp_1", "ds_1", 1_000))
        .await
        .expect("create");
    let mut summary = ExperimentSummary::default();
    summary.total = 3;
    summary.completed = 1;

    let written = store
        .update_experiment_summary(&a, &id, &summary)
        .await
        .expect("pending");
    assert!(!written, "a pending experiment keeps its summary");

    let moved = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Pending,
            ExperimentStatus::Running,
            None,
        )
        .await
        .expect("to running");
    assert!(moved);
    let written = store
        .update_experiment_summary(&a, &id, &summary)
        .await
        .expect("running");
    assert!(written);
    assert_eq!(
        get(&store, &a, "exp_1").await.expect("stored").summary,
        summary
    );

    let moved = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Running,
            ExperimentStatus::Completed,
            None,
        )
        .await
        .expect("to completed");
    assert!(moved);
    let completed = get(&store, &a, "exp_1").await.expect("stored");
    assert!(completed.finished_at.is_some(), "finished_at is set");
    let mut late = ExperimentSummary::default();
    late.total = 9;
    let written = store
        .update_experiment_summary(&a, &id, &late)
        .await
        .expect("completed");
    assert!(!written, "a finished experiment keeps its summary");
    let missing = store
        .update_experiment_summary(&a, &experiment_id("exp_missing"), &late)
        .await
        .expect("missing");
    assert!(!missing);
    assert_eq!(
        get(&store, &a, "exp_1").await.expect("stored").summary,
        summary
    );
    clean_up(&store, &[&a]).await;
}

async fn cancel_sets_the_flag(store: impl ExperimentStore) {
    let a = tenant("experiment-cancel-a");
    let b = tenant("experiment-cancel-b");
    let id = experiment_id("exp_1");
    store
        .create_experiment(&experiment(&a, "exp_1", "ds_1", 1_000))
        .await
        .expect("create");
    store.request_cancel(&a, &id).await.expect("request_cancel");
    let stored = get(&store, &a, "exp_1").await.expect("stored");
    assert!(stored.cancel_requested);
    assert_eq!(
        stored.status,
        ExperimentStatus::Pending,
        "the runner cancels it"
    );
    store.request_cancel(&a, &id).await.expect("again");

    let other = store.request_cancel(&b, &id).await;
    assert_eq!(code(other), Some(ErrorCode::NotFound), "another tenant");
    let missing = store
        .request_cancel(&a, &experiment_id("exp_missing"))
        .await;
    assert_eq!(code(missing), Some(ErrorCode::NotFound));
    clean_up(&store, &[&a]).await;
}

async fn list_ids(
    store: &impl ExperimentStore,
    tenant: &TenantId,
    dataset_id: Option<&DatasetId>,
    page_size: u32,
) -> Vec<String> {
    let mut ids = Vec::new();
    let mut page = PageRequest::first(page_size);
    loop {
        let listed = store
            .list_experiments(tenant, dataset_id, &page)
            .await
            .expect("list_experiments");
        assert!(listed.items.len() <= page.effective_limit());
        ids.extend(listed.items.iter().map(|e| e.id.to_string()));
        match listed.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return ids,
        }
    }
}

async fn list_experiments_pages_newest_first(store: impl ExperimentStore) {
    let a = tenant("experiment-list-a");
    let b = tenant("experiment-list-b");
    for (id, ds, at) in [
        ("exp_b", "ds_1", 2_000),
        ("exp_a", "ds_2", 2_000),
        ("exp_c", "ds_1", 3_000),
        ("exp_d", "ds_1", 1_000),
    ] {
        store
            .create_experiment(&experiment(&a, id, ds, at))
            .await
            .expect("create");
    }
    store
        .create_experiment(&experiment(&b, "exp_e", "ds_1", 5_000))
        .await
        .expect("create in b");

    let all = ["exp_c", "exp_a", "exp_b", "exp_d"];
    assert_eq!(list_ids(&store, &a, None, 50).await, all);
    assert_eq!(list_ids(&store, &a, None, 1).await, all, "one per page");
    assert_eq!(
        list_ids(&store, &a, Some(&dataset("ds_1")), 2).await,
        ["exp_c", "exp_b", "exp_d"]
    );
    assert_eq!(list_ids(&store, &b, None, 50).await, ["exp_e"]);

    let first = store
        .list_experiments(&a, None, &PageRequest::first(2))
        .await
        .expect("first page");
    store
        .create_experiment(&experiment(&a, "exp_new", "ds_1", 9_000))
        .await
        .expect("a write between pages");
    let next = PageRequest {
        cursor: first.next_cursor,
        ..PageRequest::first(10)
    };
    let rest: Vec<String> = store
        .list_experiments(&a, None, &next)
        .await
        .expect("second page")
        .items
        .iter()
        .map(|e| e.id.to_string())
        .collect();
    assert_eq!(rest, ["exp_b", "exp_d"], "the cursor survives writes");

    let malformed = PageRequest {
        cursor: Some("not a cursor".to_owned()),
        ..PageRequest::first(10)
    };
    let listed = store.list_experiments(&a, None, &malformed).await;
    assert_eq!(code(listed), Some(ErrorCode::InvalidInput));
    clean_up(&store, &[&a, &b]).await;
}

async fn results_get_increasing_seqs(store: impl ExperimentStore) {
    let a = tenant("experiment-seqs");
    let stored = experiment(&a, "exp_1", "ds_1", 1_000);
    create_running(&store, &stored).await;

    let mut written = result("exp_1", "item_1", None);
    written.seq = 999;
    let first = store.put_item_result(&a, &written).await.expect("put");
    let second = store
        .put_item_result(&a, &result("exp_1", "item_2", None))
        .await
        .expect("put");
    let mut retry = result("exp_1", "item_1", Some(7));
    retry.attempts = 2;
    let third = store.put_item_result(&a, &retry).await.expect("retry");
    assert!(first >= 1, "seqs start at 1");
    assert!(
        first < second && second < third,
        "{first} < {second} < {third}"
    );

    let listed = store
        .list_item_results(&a, &stored.id, &PageRequest::first(10))
        .await
        .expect("list");
    let mut expected_retry = retry;
    expected_retry.seq = third;
    let mut expected_second = result("exp_1", "item_2", None);
    expected_second.seq = second;
    assert_eq!(
        listed.items,
        [expected_retry, expected_second],
        "a retry replaces"
    );
    clean_up(&store, &[&a]).await;
}

async fn concurrent_results_get_distinct_seqs(store: impl ExperimentStore) {
    let a = tenant("experiment-concurrent-seqs");
    let stored = experiment(&a, "exp_1", "ds_1", 1_000);
    create_running(&store, &stored).await;
    let writes: Vec<ItemResult> = (0..20)
        .map(|n| result("exp_1", &format!("item_{n:02}"), None))
        .collect();
    let returned = futures_util::future::join_all(
        writes
            .iter()
            .map(|written| store.put_item_result(&a, written)),
    )
    .await;
    let mut seqs: Vec<u64> = returned
        .into_iter()
        .map(|seq| seq.expect("concurrent put_item_result"))
        .collect();
    seqs.sort_unstable();
    let read: Vec<u64> = store
        .item_results_since(&a, &stored.id, 0, MAX_EXPERIMENT_BATCH)
        .await
        .expect("item_results_since")
        .iter()
        .map(|result| result.seq)
        .collect();
    assert_eq!(read, seqs, "each write has its own seq, read back in order");
    let mut distinct = seqs.clone();
    distinct.dedup();
    assert_eq!(distinct, seqs, "no two writes share a seq");
    clean_up(&store, &[&a]).await;
}

async fn results_need_a_live_experiment(store: impl ExperimentStore) {
    let a = tenant("experiment-results-live-a");
    let b = tenant("experiment-results-live-b");
    let pending = experiment(&a, "exp_1", "ds_1", 1_000);
    store.create_experiment(&pending).await.expect("create");
    store
        .put_item_result(&a, &result("exp_1", "item_1", None))
        .await
        .expect("a pending experiment takes results");

    let missing = store
        .put_item_result(&a, &result("exp_missing", "item_1", None))
        .await;
    assert_eq!(code(missing), Some(ErrorCode::NotFound));
    let other = store
        .put_item_result(&b, &result("exp_1", "item_1", None))
        .await;
    assert_eq!(code(other), Some(ErrorCode::NotFound), "another tenant");

    let moved = store
        .transition_experiment(
            &a,
            &pending.id,
            ExperimentStatus::Pending,
            ExperimentStatus::Cancelled,
            None,
        )
        .await
        .expect("cancel");
    assert!(moved);
    let late = store
        .put_item_result(&a, &result("exp_1", "item_2", None))
        .await;
    assert_eq!(
        code(late),
        Some(ErrorCode::Conflict),
        "a terminal experiment"
    );
    let listed = store
        .list_item_results(&a, &pending.id, &PageRequest::first(10))
        .await
        .expect("list");
    assert_eq!(listed.items.len(), 1);
    clean_up(&store, &[&a]).await;
}

/// A page of results with large outputs ends at [`MAX_PAGE_BYTES`], well before the
/// limit, and the cursor still reaches every one.
async fn large_results_page_by_bytes(store: impl ExperimentStore) {
    let a = tenant("experiment-results-bytes");
    let stored = experiment(&a, "exp_1", "ds_1", 1_000);
    create_running(&store, &stored).await;
    let big = 1024 * 1024;
    let count = MAX_PAGE_BYTES / big + 4;
    // The budget is used, not just respected: records carry some overhead per backend.
    let full_page = MAX_PAGE_BYTES / (big + 4096);
    for n in 0..count {
        let mut put = result("exp_1", &format!("item_{n:02}"), None);
        put.output = Some(serde_json::Value::String("x".repeat(big)));
        store.put_item_result(&a, &put).await.expect("put");
    }

    let mut ids = Vec::new();
    let mut pages = 0;
    let mut page = PageRequest::first(100);
    loop {
        let listed = store
            .list_item_results(&a, &stored.id, &page)
            .await
            .expect("list");
        if pages == 0 {
            assert!(
                listed.items.len() >= full_page,
                "a first page of {}",
                listed.items.len()
            );
        }
        assert!(
            !listed.items.is_empty(),
            "every page keeps at least one result"
        );
        assert!(
            listed.items.len() * big <= MAX_PAGE_BYTES,
            "page of {} results",
            listed.items.len()
        );
        pages += 1;
        ids.extend(listed.items.iter().map(|r| r.item_id.to_string()));
        match listed.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert!(pages > 1, "the byte budget cuts the first page");
    let expected: Vec<_> = (0..count).map(|n| format!("item_{n:02}")).collect();
    assert_eq!(ids, expected);
}

/// A result larger than the whole budget makes a page on its own, and the cursor still
/// reaches the results after it.
async fn an_oversized_result_pages_alone(store: impl ExperimentStore) {
    let a = tenant("experiment-results-oversized");
    let stored = experiment(&a, "exp_1", "ds_1", 1_000);
    create_running(&store, &stored).await;
    let mut huge = result("exp_1", "item_0", None);
    huge.output = Some(serde_json::Value::String("x".repeat(MAX_PAGE_BYTES + 10)));
    store.put_item_result(&a, &huge).await.expect("put");
    for id in ["item_1", "item_2"] {
        store
            .put_item_result(&a, &result("exp_1", id, None))
            .await
            .expect("put");
    }

    let first = store
        .list_item_results(&a, &stored.id, &PageRequest::first(100))
        .await
        .expect("list");
    assert_eq!(first.items.len(), 1, "the oversized result alone");
    let page = PageRequest {
        limit: 100,
        cursor: Some(
            first
                .next_cursor
                .expect("a next page after the oversized result"),
        ),
    };
    let rest = store
        .list_item_results(&a, &stored.id, &page)
        .await
        .expect("list the rest");
    let ids: Vec<_> = rest.items.iter().map(|r| r.item_id.to_string()).collect();
    assert_eq!(ids, ["item_1", "item_2"]);
    assert_eq!(rest.next_cursor, None);
}

async fn list_item_results_pages_by_item(store: impl ExperimentStore) {
    let a = tenant("experiment-results-list");
    let stored = experiment(&a, "exp_1", "ds_1", 1_000);
    create_running(&store, &stored).await;
    for id in ["item_c", "item_a", "item_d", "item_b"] {
        store
            .put_item_result(&a, &result("exp_1", id, None))
            .await
            .expect("put");
    }

    let mut ids = Vec::new();
    let mut page = PageRequest::first(3);
    loop {
        let listed = store
            .list_item_results(&a, &stored.id, &page)
            .await
            .expect("list");
        ids.extend(listed.items.iter().map(|r| r.item_id.to_string()));
        match listed.next_cursor {
            Some(cursor) => {
                // A write between two pages does not move the cursor.
                store
                    .put_item_result(&a, &result("exp_1", "item_0", None))
                    .await
                    .expect("put between pages");
                page.cursor = Some(cursor);
            }
            None => break,
        }
    }
    assert_eq!(ids, ["item_a", "item_b", "item_c", "item_d"]);

    let empty = store
        .list_item_results(&a, &experiment_id("exp_missing"), &PageRequest::first(3))
        .await
        .expect("a missing experiment");
    assert_eq!(empty.items, Vec::new());
    let malformed = PageRequest {
        cursor: Some("not an id!".to_owned()),
        ..PageRequest::first(3)
    };
    let listed = store.list_item_results(&a, &stored.id, &malformed).await;
    assert_eq!(code(listed), Some(ErrorCode::InvalidInput));
    clean_up(&store, &[&a]).await;
}

async fn item_results_since_reads_by_seq(store: impl ExperimentStore) {
    let a = tenant("experiment-results-since-a");
    let b = tenant("experiment-results-since-b");
    let stored = experiment(&a, "exp_1", "ds_1", 1_000);
    create_running(&store, &stored).await;
    let mut seqs = Vec::new();
    for id in ["item_c", "item_a", "item_b", "item_c"] {
        let seq = store
            .put_item_result(&a, &result("exp_1", id, None))
            .await
            .expect("put");
        seqs.push(seq);
    }

    let read = |after: u64, limit: u32| store.item_results_since(&a, &stored.id, after, limit);
    let all = read(0, 10).await.expect("all");
    let order: Vec<(String, u64)> = all.iter().map(|r| (r.item_id.to_string(), r.seq)).collect();
    assert_eq!(
        order,
        [
            ("item_a".to_owned(), seqs[1]),
            ("item_b".to_owned(), seqs[2]),
            ("item_c".to_owned(), seqs[3]),
        ],
        "by seq, a replaced result only at its new seq"
    );
    let after_first = read(seqs[1], 1).await.expect("after the first");
    assert_eq!(after_first, all[1..2]);
    assert_eq!(read(seqs[3], 10).await.expect("caught up"), Vec::new());

    for limit in [0, MAX_EXPERIMENT_BATCH + 1] {
        assert_eq!(
            code(read(0, limit).await),
            Some(ErrorCode::InvalidInput),
            "{limit}"
        );
    }
    let other = store
        .item_results_since(&b, &stored.id, 0, 10)
        .await
        .expect("another tenant");
    assert_eq!(other, Vec::new());
    clean_up(&store, &[&a]).await;
}

async fn delete_removes_results(store: impl ExperimentStore) {
    let a = tenant("experiment-delete-a");
    let b = tenant("experiment-delete-b");
    let doomed = experiment(&a, "exp_1", "ds_1", 1_000);
    let kept = experiment(&b, "exp_1", "ds_1", 1_000);
    create_running(&store, &doomed).await;
    create_running(&store, &kept).await;
    store
        .put_item_result(&a, &result("exp_1", "item_1", None))
        .await
        .expect("put in a");
    store
        .put_item_result(&b, &result("exp_1", "item_1", None))
        .await
        .expect("put in b");

    store
        .delete_experiment(&a, &doomed.id)
        .await
        .expect("delete");
    store
        .delete_experiment(&a, &doomed.id)
        .await
        .expect("idempotent");
    assert_eq!(get(&store, &a, "exp_1").await, None);
    let results = store
        .item_results_since(&a, &doomed.id, 0, 10)
        .await
        .expect("results");
    assert_eq!(results, Vec::new());
    let late = store
        .put_item_result(&a, &result("exp_1", "item_2", None))
        .await;
    assert_eq!(code(late), Some(ErrorCode::NotFound), "a late writer");

    create_running(&store, &doomed).await;
    let recreated = store
        .item_results_since(&a, &doomed.id, 0, 10)
        .await
        .expect("results of a new experiment with the same id");
    assert_eq!(recreated, Vec::new());

    assert_eq!(
        get(&store, &b, "exp_1").await.map(|e| e.id),
        Some(kept.id.clone())
    );
    let other = store
        .item_results_since(&b, &kept.id, 0, 10)
        .await
        .expect("another tenant");
    assert_eq!(other.len(), 1);
    clean_up(&store, &[&a, &b]).await;
}

async fn purge(store: &impl ExperimentStore, tenant: &TenantId, ds: &str, id: &str) -> Vec<u128> {
    let purged = store
        .purge_item_results(tenant, &dataset(ds), &item(id))
        .await
        .expect("purge_item_results");
    assert!(!purged.truncated);
    purged
        .trace_ids
        .iter()
        .map(ToString::to_string)
        .map(|hex| u128::from_str_radix(&hex, 16).expect("a hex trace id"))
        .collect()
}

/// `MAX_PURGED_TRACE_IDS + 1` results of one item, each in its own experiment with its own
/// trace: the purge returns the first `MAX_PURGED_TRACE_IDS` trace ids and sets
/// `truncated` (RFC 0017). Calls run [`CONCURRENCY`] at a time to keep it fast.
async fn purged_trace_ids_stop_at_the_cap(store: impl ExperimentStore) {
    const CONCURRENCY: usize = 32;
    let t = tenant("experiment-purge-cap");
    let count = MAX_PURGED_TRACE_IDS + 1;
    let ids: Vec<String> = (0..count).map(|n| format!("exp_{n:05}")).collect();
    stream::iter(ids.iter().enumerate())
        .for_each_concurrent(CONCURRENCY, |(n, id)| {
            let (store, t) = (&store, &t);
            async move {
                create_running(store, &experiment(t, id, "ds_1", 1_000)).await;
                let trace = u128::try_from(n).expect("fits") + 1;
                store
                    .put_item_result(t, &result(id, "item_1", Some(trace)))
                    .await
                    .expect("put");
            }
        })
        .await;

    let purged = store
        .purge_item_results(&t, &dataset("ds_1"), &item("item_1"))
        .await
        .expect("purge_item_results");
    assert!(purged.truncated, "one trace id past the cap");
    assert_eq!(purged.trace_ids.len(), MAX_PURGED_TRACE_IDS);
    let first = purged.trace_ids.first().map(ToString::to_string);
    assert_eq!(
        first,
        Some(TraceId::from_u128(1).to_string()),
        "the lowest ids, sorted"
    );

    store
        .drop_purge_tombstones(&t, &dataset("ds_1"), &item("item_1"))
        .await
        .expect("drop");
    stream::iter(&ids)
        .for_each_concurrent(CONCURRENCY, |id| {
            let store = &store;
            let t = &t;
            async move {
                store
                    .delete_experiment(t, &experiment_id(id))
                    .await
                    .expect("delete");
            }
        })
        .await;
}

#[expect(
    clippy::too_many_lines,
    reason = "a flat scenario: rustfmt spreads each call over several lines"
)]
async fn purge_keeps_trace_ids_in_a_tombstone(store: impl ExperimentStore) {
    let a = tenant("experiment-purge-a");
    let b = tenant("experiment-purge-b");
    for (tenant, id, ds) in [
        (&a, "exp_1", "ds_1"),
        (&a, "exp_2", "ds_1"),
        (&a, "exp_3", "ds_2"),
        (&a, "exp_4", "ds_1"),
        (&b, "exp_1", "ds_1"),
    ] {
        create_running(&store, &experiment(tenant, id, ds, 1_000)).await;
    }
    for (tenant, exp, id, trace) in [
        (&a, "exp_1", "item_1", Some(3)),
        (&a, "exp_1", "item_2", Some(9)),
        (&a, "exp_2", "item_1", Some(1)),
        (&a, "exp_3", "item_1", Some(5)),
        (&a, "exp_4", "item_1", None),
        (&b, "exp_1", "item_1", Some(7)),
    ] {
        store
            .put_item_result(tenant, &result(exp, id, trace))
            .await
            .expect("put");
    }

    assert_eq!(purge(&store, &a, "ds_1", "item_1").await, [1, 3]);
    let items = |tenant: &TenantId, exp: &str| {
        let (tenant, exp) = (tenant.clone(), experiment_id(exp));
        let store = &store;
        async move {
            store
                .list_item_results(&tenant, &exp, &PageRequest::first(10))
                .await
                .expect("list")
                .items
                .iter()
                .map(|r| r.item_id.to_string())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(items(&a, "exp_1").await, ["item_2"]);
    assert_eq!(items(&a, "exp_2").await, Vec::<String>::new());
    assert_eq!(items(&a, "exp_3").await, ["item_1"], "another dataset");
    assert_eq!(
        items(&a, "exp_4").await,
        Vec::<String>::new(),
        "a result without a trace is deleted too"
    );
    assert_eq!(items(&b, "exp_1").await, ["item_1"], "another tenant");

    assert_eq!(
        purge(&store, &a, "ds_1", "item_1").await,
        [1, 3],
        "a repeated call reads the tombstone"
    );
    store
        .delete_experiment(&a, &experiment_id("exp_1"))
        .await
        .expect("delete");
    assert_eq!(
        purge(&store, &a, "ds_1", "item_1").await,
        [1, 3],
        "delete_experiment leaves tombstones"
    );

    let ds = dataset("ds_1");
    let id = item("item_1");
    store
        .drop_purge_tombstones(&a, &ds, &id)
        .await
        .expect("drop");
    store
        .drop_purge_tombstones(&a, &ds, &id)
        .await
        .expect("idempotent");
    assert_eq!(
        purge(&store, &a, "ds_1", "item_1").await,
        Vec::<u128>::new()
    );
    assert_eq!(
        purge(&store, &b, "ds_1", "item_1").await,
        [7],
        "b kept its own"
    );
    store
        .drop_purge_tombstones(&b, &ds, &id)
        .await
        .expect("drop in b");
    clean_up(&store, &[&a, &b]).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "a flat scenario: rustfmt spreads each call over several lines"
)]
async fn leases_are_all_or_nothing<Fut: Future<Output = ()>>(
    store: impl ExperimentStore,
    wait: &impl Fn(Duration) -> Fut,
) {
    let a = tenant("experiment-leases-a");
    let b = tenant("experiment-leases-b");
    let id = experiment_id("exp_1");
    let (one, two) = (worker("worker_1"), worker("worker_2"));
    let long = ClaimTtl::try_from(Duration::from_secs(60)).expect("ClaimTtl");
    let short = ClaimTtl::try_from(SHORT).expect("ClaimTtl");
    store
        .create_experiment(&experiment(&a, "exp_1", "ds_1", 1_000))
        .await
        .expect("create");

    let claimed = store.claim_experiment(&a, &id, &one, long).await;
    if matches!(&claimed, Err(err) if err.code() == ErrorCode::Unsupported) {
        let renew = store.renew_experiment_claim(&a, &id, &one, long).await;
        assert_eq!(
            code(renew),
            Some(ErrorCode::Unsupported),
            "renew without claim"
        );
        let lapsed = store.list_lapsed_experiments(Duration::ZERO, 10).await;
        assert_eq!(
            code(lapsed),
            Some(ErrorCode::Unsupported),
            "lapsed without claim"
        );
        return;
    }
    let Ok(ExperimentClaimOutcome::Claimed(lease)) = claimed else {
        panic!("a free experiment is claimed: {claimed:?}");
    };
    assert_eq!((&lease.experiment_id, &lease.owner), (&id, &one));
    assert!(lease.expires_at > Timestamp::now());

    match store.claim_experiment(&a, &id, &two, long).await {
        Ok(ExperimentClaimOutcome::Held(held)) => assert_eq!(held, lease),
        other => panic!("a live lease of another owner is held: {other:?}"),
    }
    assert!(
        matches!(
            store.claim_experiment(&a, &id, &one, long).await,
            Ok(ExperimentClaimOutcome::Claimed(_))
        ),
        "the owner claims again"
    );
    assert!(
        store
            .renew_experiment_claim(&a, &id, &one, long)
            .await
            .expect("renew")
    );
    assert!(
        !store
            .renew_experiment_claim(&a, &id, &two, long)
            .await
            .expect("renew")
    );
    assert!(
        !store
            .renew_experiment_claim(&b, &id, &one, long)
            .await
            .expect("renew")
    );

    let missing = store.claim_experiment(&b, &id, &one, long).await;
    assert_eq!(code(missing), Some(ErrorCode::NotFound), "another tenant");

    // An expired lease is free to anyone, and no longer renewable by its owner.
    assert!(matches!(
        store.claim_experiment(&a, &id, &one, short).await,
        Ok(ExperimentClaimOutcome::Claimed(_))
    ));
    wait(PAST_SHORT).await;
    assert!(
        !store
            .renew_experiment_claim(&a, &id, &one, long)
            .await
            .expect("renew")
    );
    match store.claim_experiment(&a, &id, &two, long).await {
        Ok(ExperimentClaimOutcome::Claimed(taken)) => assert_eq!(taken.owner, two),
        other => panic!("an expired lease is taken over: {other:?}"),
    }

    let moved = store
        .transition_experiment(
            &a,
            &id,
            ExperimentStatus::Pending,
            ExperimentStatus::Cancelled,
            None,
        )
        .await
        .expect("cancel");
    assert!(moved);
    assert!(matches!(
        store.claim_experiment(&a, &id, &one, long).await,
        Ok(ExperimentClaimOutcome::Finished)
    ));
    let renewed = store
        .renew_experiment_claim(&a, &id, &two, long)
        .await
        .expect("renew");
    assert!(!renewed, "a finished experiment's lease is never renewed");
    clean_up(&store, &[&a]).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "a flat scenario: rustfmt spreads each call over several lines"
)]
async fn lapsed_experiments_span_tenants<Fut: Future<Output = ()>>(
    store: impl ExperimentStore,
    wait: &impl Fn(Duration) -> Fut,
) {
    let a = tenant("experiment-lapsed-a");
    let b = tenant("experiment-lapsed-b");
    let long = ClaimTtl::try_from(Duration::from_secs(60)).expect("ClaimTtl");
    let short = ClaimTtl::try_from(SHORT).expect("ClaimTtl");
    let owner = worker("worker_1");
    let unsupported = store.list_lapsed_experiments(Duration::ZERO, 10).await;
    if code(unsupported) == Some(ErrorCode::Unsupported) {
        return; // `leases_are_all_or_nothing` checked the other two.
    }

    // Unleased: lapsed once created `grace` ago. 1970 sorts them before real ones.
    for (tenant, id, at) in [
        (&a, "exp_old", 2),
        (&b, "exp_older", 1),
        (&a, "exp_done", 0),
    ] {
        store
            .create_experiment(&experiment(tenant, id, "ds_1", at))
            .await
            .expect("create");
    }
    let moved = store
        .transition_experiment(
            &a,
            &experiment_id("exp_done"),
            ExperimentStatus::Pending,
            ExperimentStatus::Cancelled,
            None,
        )
        .await
        .expect("cancel");
    assert!(moved);
    // Leased: lapsed once the lease expired `grace` ago, pending or running.
    let live = experiment(&a, "exp_live", "ds_1", 3);
    let expired = experiment(&a, "exp_expired", "ds_1", 4);
    for stored in [&live, &expired] {
        create_running(&store, stored).await;
    }
    let pending_expired = experiment(&a, "exp_pending_expired", "ds_1", 5);
    store
        .create_experiment(&pending_expired)
        .await
        .expect("create");
    let claim = |stored: &Experiment, ttl: ClaimTtl| {
        let (tenant, id, owner, store) =
            (stored.tenant_id.clone(), stored.id.clone(), &owner, &store);
        async move {
            let outcome = store
                .claim_experiment(&tenant, &id, owner, ttl)
                .await
                .expect("claim");
            assert!(matches!(outcome, ExperimentClaimOutcome::Claimed(_)));
        }
    };
    claim(&live, long).await;
    claim(&expired, short).await;
    claim(&pending_expired, short).await;
    wait(PAST_SHORT).await;

    let ours = |listed: Vec<(TenantId, ExperimentId)>| -> Vec<String> {
        listed
            .into_iter()
            .filter(|(tenant, _)| tenant == &a || tenant == &b)
            .map(|(_, id)| id.to_string())
            .collect()
    };
    let listed = store
        .list_lapsed_experiments(Duration::ZERO, MAX_EXPERIMENT_BATCH)
        .await
        .expect("lapsed");
    let listed = ours(listed);
    assert_eq!(
        listed[..2],
        ["exp_older", "exp_old"],
        "oldest first, across tenants"
    );
    let mut leased = listed[2..].to_vec();
    leased.sort();
    assert_eq!(leased, ["exp_expired", "exp_pending_expired"]);

    let first = store
        .list_lapsed_experiments(Duration::ZERO, 1)
        .await
        .expect("limit 1");
    assert_eq!(first.len(), 1);
    let graced = store
        .list_lapsed_experiments(Duration::from_secs(3600), MAX_EXPERIMENT_BATCH)
        .await
        .expect("an hour of grace");
    assert_eq!(
        ours(graced),
        ["exp_older", "exp_old"],
        "recent expiries wait"
    );

    clean_up(&store, &[&a, &b]).await;
}

async fn lapsed_limits_are_checked(store: impl ExperimentStore) {
    let unsupported = store.list_lapsed_experiments(Duration::ZERO, 10).await;
    if code(unsupported) == Some(ErrorCode::Unsupported) {
        return;
    }
    for limit in [0, MAX_EXPERIMENT_BATCH + 1] {
        let listed = store.list_lapsed_experiments(Duration::ZERO, limit).await;
        assert_eq!(code(listed), Some(ErrorCode::InvalidInput), "{limit}");
    }
    let beyond = ClaimTtl::MAX.as_duration() + Duration::from_secs(1);
    let listed = store.list_lapsed_experiments(beyond, 10).await;
    assert_eq!(
        code(listed),
        Some(ErrorCode::InvalidInput),
        "grace beyond ClaimTtl::MAX"
    );
}

/// A result of `item_id` in `experiment` scored `value` by `exact_match`, with an output.
fn scored(experiment: &str, item_id: &str, value: f64) -> ItemResult {
    let mut scored = result(experiment, item_id, None);
    let score = Score::new(
        ScorerName::try_from("exact_match").expect("ScorerName::try_from"),
        ScoreValue::try_from(value).expect("ScoreValue::try_from"),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
    );
    scored.scores = vec![ScoreResult::Scored(score)];
    scored.output = Some(serde_json::json!("an answer"));
    scored
}

#[expect(
    clippy::too_many_lines,
    reason = "a flat scenario: rustfmt spreads each call over several lines"
)]
async fn comparisons_read_every_result(store: impl ExperimentStore) {
    let a = tenant("experiment-compare");
    let (base, other) = (experiment_id("exp_a"), experiment_id("exp_b"));
    let unsupported = store
        .compare_experiments(
            &a,
            &base,
            std::slice::from_ref(&other),
            &PageRequest::first(10),
        )
        .await;
    if code(unsupported) == Some(ErrorCode::Unsupported) {
        return;
    }
    for id in ["exp_a", "exp_b"] {
        create_running(&store, &experiment(&a, id, "ds_1", 1_000)).await;
    }
    for (exp, id, value) in [
        ("exp_a", "item_1", 1.0),
        ("exp_a", "item_2", 0.0),
        ("exp_b", "item_2", 1.0),
        ("exp_b", "item_3", 1.0),
    ] {
        store
            .put_item_result(&a, &scored(exp, id, value))
            .await
            .expect("put");
    }

    let compared = store
        .compare_experiments(
            &a,
            &base,
            std::slice::from_ref(&other),
            &PageRequest::first(2),
        )
        .await
        .expect("compare a running experiment");
    assert_eq!(compared.baseline, base);
    let ids: Vec<&ExperimentId> = compared.experiments.iter().map(|e| &e.id).collect();
    assert_eq!(ids, [&base, &other], "baseline first, in request order");
    let exact = &compared.scorers[0];
    assert_eq!(exact.mean_delta, [Some(0.0), Some(0.5)]);
    assert_eq!(
        (exact.improved[1], exact.regressed[1]),
        (1, 0),
        "item_2 only"
    );

    let mut rows = compared.items.items;
    let next = PageRequest {
        cursor: compared.items.next_cursor,
        ..PageRequest::first(2)
    };
    let rest = store
        .compare_experiments(&a, &base, &[other], &next)
        .await
        .expect("second page");
    assert_eq!(rest.items.next_cursor, None);
    rows.extend(rest.items.items);
    let ran: Vec<(String, Vec<bool>)> = rows
        .iter()
        .map(|row| {
            let ran = row.results.iter().map(Option::is_some).collect();
            (row.item_id.to_string(), ran)
        })
        .collect();
    assert_eq!(
        ran,
        [
            ("item_1".to_owned(), vec![true, false]),
            ("item_2".to_owned(), vec![true, true]),
            ("item_3".to_owned(), vec![false, true]),
        ]
    );
    let results = rows.iter().flat_map(|row| row.results.iter().flatten());
    assert!(
        results
            .into_iter()
            .all(|r| r.output.is_none() && !r.scores.is_empty()),
        "results keep their scores and leave their output out"
    );
    clean_up(&store, &[&a]).await;
}

async fn comparisons_check_their_experiments(store: impl ExperimentStore) {
    let a = tenant("experiment-compare-checks-a");
    let b = tenant("experiment-compare-checks-b");
    let (one, two, other) = (
        experiment_id("exp_1"),
        experiment_id("exp_2"),
        experiment_id("exp_other"),
    );
    let page = PageRequest::first(10);
    let unsupported = store
        .compare_experiments(&a, &one, std::slice::from_ref(&two), &page)
        .await;
    if code(unsupported) == Some(ErrorCode::Unsupported) {
        return;
    }
    for (id, ds) in [("exp_1", "ds_1"), ("exp_2", "ds_1"), ("exp_other", "ds_2")] {
        store
            .create_experiment(&experiment(&a, id, ds, 1_000))
            .await
            .expect("create");
    }
    let cases: [(&TenantId, &[ExperimentId], ErrorCode); 5] = [
        (&a, &[], ErrorCode::InvalidInput),
        (&a, std::slice::from_ref(&one), ErrorCode::InvalidInput),
        (&a, &[two.clone(), two.clone()], ErrorCode::InvalidInput),
        (&a, &[other], ErrorCode::InvalidInput),
        (&a, &[experiment_id("exp_missing")], ErrorCode::NotFound),
    ];
    for (tenant, others, expected) in cases {
        let compared = store.compare_experiments(tenant, &one, others, &page).await;
        assert_eq!(code(compared), Some(expected), "{others:?}");
    }
    let foreign = store.compare_experiments(&b, &one, &[two], &page).await;
    assert_eq!(code(foreign), Some(ErrorCode::NotFound), "another tenant");
    clean_up(&store, &[&a]).await;
}
