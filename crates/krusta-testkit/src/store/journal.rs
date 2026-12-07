//! The run journal (RFC 0012): `begin_step`, `retry_step`, `finish_step`, `get_step` and
//! `list_steps`.
//!
//! The journal is optional and needs run claims: each check passes without checking more
//! when the store answers `unsupported` for a claim or for the first journal write, and
//! the tenant checks skip on a store that keeps one tenant.

use krusta_core::claim::{ClaimOutcome, ClaimTtl, RunClaim};
use krusta_core::connector::Store;
use krusta_core::id::{AgentId, RunId, WorkerId};
use krusta_core::id::{ToolCallId, ToolName};
use krusta_core::journal::{ArgumentsHash, Payload, StepKind, StepRecord, StepState};
use krusta_core::page::PageRequest;
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::time::Timestamp;
use krusta_core::tool::ToolEffect;
use krusta_core::{Error, ErrorCode};

use super::{acme, local, unsupported};

/// Runs every journal check against stores from `make` (fresh or shared).
pub async fn run_all<S: Store, F: Fn() -> S>(make: F) {
    steps_begin_in_order_without_gaps(make()).await;
    begin_step_takes_only_first_attempts(make()).await;
    retry_step_has_one_winner_per_attempt(make()).await;
    finish_step_refuses_what_it_cannot_finish(make()).await;
    finish_step_writes_the_outcome_and_the_run(make()).await;
    stale_fences_write_no_steps(make()).await;
    mismatched_arguments_write_no_steps(make()).await;
    journals_stay_in_their_tenant(make()).await;
    journal_writes_stay_in_their_tenant(make()).await;
    steps_read_back_and_page_in_order(make()).await;
    seqs_past_the_end_are_missing(make()).await;
    cursors_at_the_edges_list_what_follows_them(make()).await;
}

/// For a backend's own tests: panics unless `store` keeps run claims and a journal, so the
/// checks of [`run_all`] run on it instead of being skipped.
pub async fn keeps_a_journal(store: impl Store) {
    let (run, _claim) = journaled_run(&store)
        .await
        .expect("the store keeps run claims and a journal");
    assert!(
        store
            .get_step(&local(), &run.id, 0)
            .await
            .expect("get_step")
            .is_some(),
        "begin_step wrote no step"
    );
}

/// A stored, running, claimed run, or `None` when the store has no claims.
async fn claimed_run(store: &impl Store) -> Option<(Run, RunClaim)> {
    let mut run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    run.transition(RunStatus::Running)
        .expect("Run::transition to running");
    store.put_run(&run).await.expect("put_run");
    let outcome = store
        .claim_run(
            &run.tenant_id,
            &run.id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await;
    if unsupported(&outcome) {
        return None;
    }
    match outcome.expect("claim_run") {
        ClaimOutcome::Claimed(claim) => Some((run, claim)),
        other => panic!("the first claim of a run was not taken: {other:?}"),
    }
}

fn step(run: &RunId, seq: u64) -> StepRecord {
    StepRecord::started(
        local(),
        run.clone(),
        seq,
        StepKind::ModelCall { model: "m".into() },
        Timestamp::now(),
    )
}

fn completed(mut record: StepRecord, attempt: u32) -> StepRecord {
    record.attempt = attempt;
    record.state = StepState::Completed {
        output: Payload::Inline {
            value: serde_json::json!({ "answer": record.seq }),
        },
    };
    record.finished_at = Some(Timestamp::now());
    record.usage = Some(Usage {
        input_tokens: 3,
        output_tokens: 5,
    });
    record
}

/// A claimed run whose first `begin_step` succeeded, or `None` when the store keeps no
/// claims or no journal.
async fn journaled_run(store: &impl Store) -> Option<(Run, RunClaim)> {
    let (run, claim) = claimed_run(store).await?;
    let first = store
        .begin_step(&local(), &step(&run.id, 0), &claim.fence())
        .await;
    if unsupported(&first) {
        return None;
    }
    first.expect("begin_step (seq 0)");
    Some((run, claim))
}

fn assert_code<T: std::fmt::Debug>(result: krusta_core::Result<T>, code: ErrorCode, what: &str) {
    match result {
        Err(err) => assert_eq!(err.code(), code, "{what}: {err}"),
        Ok(value) => panic!("{what}: expected {code:?}, got Ok({value:?})"),
    }
}

/// Asserts that `run` and its journal are as `journaled_run` left them: one step, still
/// started at attempt 1.
async fn assert_untouched(store: &impl Store, run: &Run, what: &str) {
    let stored = store
        .get_step(&local(), &run.id, 0)
        .await
        .expect("get_step")
        .expect("step 0 is stored");
    assert_eq!(
        (stored.attempt, stored.state),
        (1, StepState::Started),
        "{what} changed the step"
    );
    assert_eq!(
        seqs(store, &run.id, None).await,
        vec![0],
        "{what} wrote a step"
    );
    assert_eq!(
        store
            .get_run(&local(), &run.id)
            .await
            .expect("get_run")
            .as_ref(),
        Some(run),
        "{what} changed the run"
    );
}

async fn seqs(store: &impl Store, run: &RunId, after: Option<u64>) -> Vec<u64> {
    store
        .list_steps(&local(), run, after, &PageRequest::default())
        .await
        .expect("list_steps")
        .items
        .iter()
        .map(|step| step.seq)
        .collect()
}

/// Records read back as written, with `get_step` and `list_steps`, and pages of
/// `list_steps` follow each other in `seq` order, also after `after`.
#[expect(
    clippy::cognitive_complexity,
    reason = "a flat list of assertions, each one line of the contract"
)]
pub async fn steps_read_back_and_page_in_order(store: impl Store) {
    let Some((run, claim)) = journaled_run(&store).await else {
        return;
    };
    let written = write_tool_steps(&store, &run, &claim).await;
    for record in &written {
        assert_eq!(
            store
                .get_step(&local(), &run.id, record.seq)
                .await
                .expect("get_step")
                .as_ref(),
            Some(record),
            "step {} read back otherwise",
            record.seq
        );
    }
    assert_eq!(list_two_at_a_time(&store, &run.id, None).await, written);
    assert_eq!(
        list_two_at_a_time(&store, &run.id, Some(1)).await,
        written[2..]
    );
    assert_eq!(seqs(&store, &run.id, Some(4)).await, Vec::<u64>::new());
    assert_eq!(
        seqs(&store, &run.id, Some(u64::MAX)).await,
        Vec::<u64>::new()
    );
    assert_eq!(
        store
            .get_step(&local(), &run.id, u64::MAX)
            .await
            .expect("get_step (u64::MAX)"),
        None
    );
}

/// A `seq` no record can have, `u64::MAX`, is never the next one and never found, even
/// where storage holds smaller numbers only: `begin_step` is `conflict`, `retry_step` and
/// `finish_step` are `not_found`.
pub async fn seqs_past_the_end_are_missing(store: impl Store) {
    let Some((run, claim)) = journaled_run(&store).await else {
        return;
    };
    let fence = claim.fence();
    assert_code(
        store
            .begin_step(&local(), &step(&run.id, u64::MAX), &fence)
            .await,
        ErrorCode::Conflict,
        "begin_step (seq u64::MAX)",
    );
    assert_code(
        store
            .retry_step(&local(), &run.id, u64::MAX, 1, &fence)
            .await,
        ErrorCode::NotFound,
        "retry_step (seq u64::MAX)",
    );
    assert_code(
        store
            .finish_step(
                &local(),
                &completed(step(&run.id, u64::MAX), 1),
                &run,
                &fence,
            )
            .await,
        ErrorCode::NotFound,
        "finish_step (seq u64::MAX)",
    );
    assert_untouched(&store, &run, "a seq past the end").await;
}

/// `list_steps` reads a page's cursor as the last `seq` listed: a negative one lists from
/// the start (or from `after`), the cursor of `i64::MAX` and an `after` of `u64::MAX` list
/// nothing, and a cursor that is not a number is `invalid_input`.
pub async fn cursors_at_the_edges_list_what_follows_them(store: impl Store) {
    let Some((run, claim)) = journaled_run(&store).await else {
        return;
    };
    store
        .begin_step(&local(), &step(&run.id, 1), &claim.fence())
        .await
        .expect("begin_step (seq 1)");
    let listed = |after: Option<u64>, cursor: &str| {
        let page = PageRequest {
            cursor: Some(cursor.to_owned()),
            ..PageRequest::default()
        };
        let (store, run) = (&store, &run.id);
        async move {
            store
                .list_steps(&local(), run, after, &page)
                .await
                .map(|page| page.items.iter().map(|step| step.seq).collect::<Vec<_>>())
        }
    };
    assert_eq!(listed(None, "-5").await.expect("negative cursor"), [0, 1]);
    assert_eq!(
        listed(Some(0), "-5").await.expect("negative cursor, after"),
        [1]
    );
    assert_eq!(listed(None, "0").await.expect("cursor 0"), [1]);
    assert_eq!(
        listed(None, &i64::MAX.to_string())
            .await
            .expect("cursor i64::MAX"),
        Vec::<u64>::new()
    );
    assert_eq!(
        listed(Some(u64::MAX), "-1").await.expect("after u64::MAX"),
        Vec::<u64>::new()
    );
    assert_code(
        listed(None, "not a cursor").await,
        ErrorCode::InvalidInput,
        "list_steps (bad cursor)",
    );
}

/// Adds tool calls 1 to 4 after the model call 0 of `journaled_run`, finishes step 2
/// (completed), 3 (failed) and 4 (cancelled), and returns the five records as stored.
async fn write_tool_steps(store: &impl Store, run: &Run, claim: &RunClaim) -> Vec<StepRecord> {
    let fence = claim.fence();
    let mut written = vec![
        store
            .get_step(&local(), &run.id, 0)
            .await
            .expect("get_step")
            .expect("step 0 is stored"),
    ];
    for seq in 1..5 {
        let mut record = step(&run.id, seq);
        let arguments = serde_json::json!({ "seq": seq });
        record.kind = StepKind::ToolCall {
            call_id: ToolCallId::generate(),
            name: ToolName::from_static("lookup"),
            arguments_hash: ArgumentsHash::of(&arguments),
            arguments: Payload::Inline { value: arguments },
            effect: ToolEffect::Idempotent,
        };
        store
            .begin_step(&local(), &record, &fence)
            .await
            .expect("begin_step");
        written.push(record);
    }
    let mut failed = written[3].clone();
    failed.state = StepState::Failed {
        error: Error::new(ErrorCode::Tool, "lookup failed").to_body(),
    };
    failed.finished_at = Some(Timestamp::now());
    let mut cancelled = written[4].clone();
    cancelled.state = StepState::Cancelled;
    cancelled.finished_at = Some(Timestamp::now());
    for (seq, finished) in [
        (2, completed(written[2].clone(), 1)),
        (3, failed),
        (4, cancelled),
    ] {
        store
            .finish_step(&local(), &finished, run, &fence)
            .await
            .expect("finish_step");
        written[seq] = finished;
    }
    written
}

/// Every record of `run` after `after`, read in pages of two.
async fn list_two_at_a_time(
    store: &impl Store,
    run: &RunId,
    after: Option<u64>,
) -> Vec<StepRecord> {
    let mut read = Vec::new();
    let mut page = PageRequest::first(2);
    // Five records take three pages; a backend that ignores the cursor fails, not hangs.
    for _ in 0..4 {
        let listed = store
            .list_steps(&local(), run, after, &page)
            .await
            .expect("list_steps");
        assert!(listed.items.len() <= 2, "a page holds at most its limit");
        read.extend(listed.items);
        match listed.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return read,
        }
    }
    panic!("list_steps kept returning a next cursor: {read:?}");
}

/// `begin_step` takes only the run's next `seq`: 0 first, then the highest plus one, so
/// a repeated or skipped number is `conflict`. `list_steps` returns them in order.
pub async fn steps_begin_in_order_without_gaps(store: impl Store) {
    let Some((run, claim)) = journaled_run(&store).await else {
        return;
    };
    let fence = claim.fence();
    assert_code(
        store.begin_step(&local(), &step(&run.id, 0), &fence).await,
        ErrorCode::Conflict,
        "begin_step (seq 0 again)",
    );
    assert_code(
        store.begin_step(&local(), &step(&run.id, 2), &fence).await,
        ErrorCode::Conflict,
        "begin_step (gap)",
    );
    store
        .begin_step(&local(), &step(&run.id, 1), &fence)
        .await
        .expect("begin_step (seq 1)");
    assert_eq!(seqs(&store, &run.id, None).await, vec![0, 1]);
    assert_eq!(seqs(&store, &run.id, Some(0)).await, vec![1]);
    let stored = store
        .get_step(&local(), &run.id, 1)
        .await
        .expect("get_step")
        .expect("step 1 is stored");
    let expected = step(&run.id, 1);
    assert_eq!(
        (&stored.tenant_id, &stored.run_id, stored.seq, &stored.kind),
        (&expected.tenant_id, &expected.run_id, 1, &expected.kind)
    );
    assert_eq!((stored.attempt, stored.state), (1, StepState::Started));
    assert_eq!(
        store
            .get_step(&local(), &run.id, 7)
            .await
            .expect("get_step (missing)"),
        None
    );
}

/// `begin_step` takes a `started` record at attempt 1, without an outcome's fields and of
/// a known kind; anything else is `invalid_input` and writes nothing.
pub async fn begin_step_takes_only_first_attempts(store: impl Store) {
    let Some((run, claim)) = journaled_run(&store).await else {
        return;
    };
    let mut second = step(&run.id, 1);
    second.attempt = 2;
    assert_code(
        store.begin_step(&local(), &second, &claim.fence()).await,
        ErrorCode::InvalidInput,
        "begin_step (attempt 2)",
    );
    assert_code(
        store
            .begin_step(&local(), &completed(step(&run.id, 1), 1), &claim.fence())
            .await,
        ErrorCode::InvalidInput,
        "begin_step (with an outcome)",
    );
    let finished = completed(step(&run.id, 1), 1);
    let mut with_finished_at = step(&run.id, 1);
    with_finished_at.finished_at = finished.finished_at;
    let mut with_usage = step(&run.id, 1);
    with_usage.usage = finished.usage;
    let mut unknown_kind = step(&run.id, 1);
    unknown_kind.kind = StepKind::Unknown;
    for (record, what) in [
        (with_finished_at, "begin_step (started with finished_at)"),
        (with_usage, "begin_step (started with usage)"),
        (unknown_kind, "begin_step (unknown kind)"),
    ] {
        assert_code(
            store.begin_step(&local(), &record, &claim.fence()).await,
            ErrorCode::InvalidInput,
            what,
        );
    }
    assert_eq!(seqs(&store, &run.id, None).await, vec![0]);
}

/// `retry_step` raises the attempt of a `started` record by one and restarts its
/// `started_at`, changing nothing else, once per attempt: a second retry of the same
/// attempt is `conflict`, a missing record `not_found`, and a finished record cannot be
/// retried.
pub async fn retry_step_has_one_winner_per_attempt(store: impl Store) {
    let Some((run, claim)) = claimed_run(&store).await else {
        return;
    };
    let fence = claim.fence();
    // Started long ago, so the new attempt's `started_at` is later whatever clock the store
    // reads (the database's or the process's).
    let mut first = step(&run.id, 0);
    first.started_at = Timestamp(1);
    let began = store.begin_step(&local(), &first, &fence).await;
    if unsupported(&began) {
        return;
    }
    began.expect("begin_step (seq 0)");
    store
        .retry_step(&local(), &run.id, 0, 1, &fence)
        .await
        .expect("retry_step (attempt 1)");
    assert_code(
        store.retry_step(&local(), &run.id, 0, 1, &fence).await,
        ErrorCode::Conflict,
        "retry_step (attempt 1 again)",
    );
    let stored = store
        .get_step(&local(), &run.id, 0)
        .await
        .expect("get_step")
        .expect("step 0 is stored");
    assert!(
        stored.started_at > first.started_at,
        "retry_step kept the old started_at"
    );
    let mut expected = first;
    expected.attempt = 2;
    expected.started_at = stored.started_at;
    assert_eq!(stored, expected, "retry_step changed more than the attempt");
    assert_code(
        store.retry_step(&local(), &run.id, 9, 1, &fence).await,
        ErrorCode::NotFound,
        "retry_step (missing)",
    );
    store
        .finish_step(&local(), &completed(stored, 2), &run, &fence)
        .await
        .expect("finish_step");
    assert_code(
        store.retry_step(&local(), &run.id, 0, 2, &fence).await,
        ErrorCode::Conflict,
        "retry_step (finished)",
    );
}

/// A started step at attempt 2 and the run as `finish_step` writes it, or `None` when the
/// store keeps no claims or no journal.
async fn retried_step(store: &impl Store) -> Option<(Run, RunClaim, StepRecord, Run)> {
    let (run, claim) = journaled_run(store).await?;
    store
        .retry_step(&local(), &run.id, 0, 1, &claim.fence())
        .await
        .expect("retry_step");
    let started = store
        .get_step(&local(), &run.id, 0)
        .await
        .expect("get_step")
        .expect("step 0 is stored");
    let mut next_run = run.clone();
    next_run.usage = Usage {
        input_tokens: 3,
        output_tokens: 5,
    };
    next_run.usage_through_seq = Some(0);
    Some((run, claim, started, next_run))
}

/// `finish_step` refuses an older attempt (`conflict`), a record without an outcome, a
/// `finished_at` or a known state (`invalid_input`) and a missing record (`not_found`), and
/// changes neither the step nor the run.
pub async fn finish_step_refuses_what_it_cannot_finish(store: impl Store) {
    let Some((run, claim, started, next_run)) = retried_step(&store).await else {
        return;
    };
    let fence = claim.fence();
    assert_code(
        store
            .finish_step(&local(), &completed(started.clone(), 1), &next_run, &fence)
            .await,
        ErrorCode::Conflict,
        "finish_step (older attempt)",
    );
    assert_code(
        store
            .finish_step(&local(), &step(&run.id, 0), &next_run, &fence)
            .await,
        ErrorCode::InvalidInput,
        "finish_step (no outcome)",
    );
    let mut no_finished_at = completed(started.clone(), 2);
    no_finished_at.finished_at = None;
    let mut unknown_state = completed(started.clone(), 2);
    unknown_state.state = StepState::Unknown;
    let mut unknown_output = completed(started.clone(), 2);
    unknown_output.state = StepState::Completed {
        output: Payload::Unknown,
    };
    for (record, what) in [
        (no_finished_at, "finish_step (no finished_at)"),
        (unknown_state, "finish_step (unknown state)"),
        (unknown_output, "finish_step (unknown output)"),
    ] {
        assert_code(
            store
                .finish_step(&local(), &record, &next_run, &fence)
                .await,
            ErrorCode::InvalidInput,
            what,
        );
    }
    assert_code(
        store
            .finish_step(&local(), &completed(step(&run.id, 5), 1), &next_run, &fence)
            .await,
        ErrorCode::NotFound,
        "finish_step (missing)",
    );
    assert_eq!(
        store
            .get_step(&local(), &run.id, 0)
            .await
            .expect("get_step"),
        Some(started)
    );
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(run),
        "a refused finish_step changed the run"
    );
}

/// `finish_step` writes the outcome of the current attempt, keeps the stored `kind`,
/// `attempt` and `started_at`, and writes the run; a finished step is not finished again.
pub async fn finish_step_writes_the_outcome_and_the_run(store: impl Store) {
    let Some((run, claim, started, next_run)) = retried_step(&store).await else {
        return;
    };
    let fence = claim.fence();
    let mut outcome = completed(started.clone(), 2);
    outcome.kind = StepKind::ModelCall {
        model: "other".into(),
    };
    store
        .finish_step(&local(), &outcome, &next_run, &fence)
        .await
        .expect("finish_step");
    let stored = store
        .get_step(&local(), &run.id, 0)
        .await
        .expect("get_step")
        .expect("step 0 is stored");
    let mut expected = started;
    expected.state = outcome.state.clone();
    expected.finished_at = outcome.finished_at;
    expected.usage = outcome.usage;
    assert_eq!(stored, expected, "finish_step wrote more than the outcome");
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(next_run.clone())
    );
    assert_code(
        store
            .finish_step(&local(), &outcome, &next_run, &fence)
            .await,
        ErrorCode::Conflict,
        "finish_step (finished)",
    );
}

/// After the claim is released, the old fence writes nothing: every journal write is
/// `conflict`, before `not_found` or the state checks, and `finish_step` leaves the run
/// alone. Argument errors still come first.
pub async fn stale_fences_write_no_steps(store: impl Store) {
    let Some((run, claim)) = journaled_run(&store).await else {
        return;
    };
    let fence = claim.fence();
    store
        .release_claim(&local(), &fence)
        .await
        .expect("release_claim");
    let mut changed = run.clone();
    changed.usage_through_seq = Some(0);
    let writes = [
        (
            store.begin_step(&local(), &step(&run.id, 1), &fence).await,
            "begin_step",
        ),
        (
            store.retry_step(&local(), &run.id, 0, 1, &fence).await,
            "retry_step",
        ),
        (
            store.retry_step(&local(), &run.id, 9, 1, &fence).await,
            "retry_step (missing)",
        ),
        (
            store
                .finish_step(&local(), &completed(step(&run.id, 0), 1), &changed, &fence)
                .await,
            "finish_step",
        ),
        (
            store
                .finish_step(&local(), &completed(step(&run.id, 9), 1), &changed, &fence)
                .await,
            "finish_step (missing)",
        ),
    ];
    for (result, what) in writes {
        assert_code(
            result,
            ErrorCode::Conflict,
            &format!("{what} (stale fence)"),
        );
    }
    let mut second = step(&run.id, 1);
    second.attempt = 2;
    assert_code(
        store.begin_step(&local(), &second, &fence).await,
        ErrorCode::InvalidInput,
        "begin_step (attempt 2, stale fence)",
    );
    assert_untouched(&store, &run, "a write with a stale fence").await;
}

/// Caller bugs write nothing: a `run` of `finish_step` that is not the record's run is
/// `invalid_input`; a fence of another run, or a record or run of another tenant, is
/// `internal`.
pub async fn mismatched_arguments_write_no_steps(store: impl Store) {
    let Some((run, claim)) = journaled_run(&store).await else {
        return;
    };
    let Some((other, other_claim)) = claimed_run(&store).await else {
        return;
    };
    let fence = claim.fence();
    let outcome = completed(step(&run.id, 0), 1);
    let mut changed = run.clone();
    changed.usage_through_seq = Some(0);
    assert_code(
        store.finish_step(&local(), &outcome, &other, &fence).await,
        ErrorCode::InvalidInput,
        "finish_step (run of another step)",
    );
    let mut foreign_step = step(&run.id, 1);
    foreign_step.tenant_id = acme();
    let mut foreign_outcome = outcome.clone();
    foreign_outcome.tenant_id = acme();
    let mut foreign_run = changed.clone();
    foreign_run.tenant_id = acme();
    let internal = [
        (
            store
                .begin_step(&local(), &step(&run.id, 1), &other_claim.fence())
                .await,
            "begin_step (fence of another run)",
        ),
        (
            store
                .retry_step(&local(), &run.id, 0, 1, &other_claim.fence())
                .await,
            "retry_step (fence of another run)",
        ),
        (
            store
                .finish_step(&local(), &outcome, &changed, &other_claim.fence())
                .await,
            "finish_step (fence of another run)",
        ),
        (
            store.begin_step(&local(), &foreign_step, &fence).await,
            "begin_step (record of another tenant)",
        ),
        (
            store
                .finish_step(&local(), &foreign_outcome, &changed, &fence)
                .await,
            "finish_step (record of another tenant)",
        ),
        (
            store
                .finish_step(&local(), &outcome, &foreign_run, &fence)
                .await,
            "finish_step (run of another tenant)",
        ),
    ];
    for (result, what) in internal {
        assert_code(result, ErrorCode::Internal, what);
    }
    assert_untouched(&store, &run, "a write with mismatched arguments").await;
    assert_eq!(seqs(&store, &other.id, None).await, Vec::<u64>::new());
}

/// A journal written in one tenant is not read through another.
pub async fn journals_stay_in_their_tenant(store: impl Store) {
    let Some((run, _)) = journaled_run(&store).await else {
        return;
    };
    assert_eq!(
        store
            .get_step(&acme(), &run.id, 0)
            .await
            .expect("get_step (acme)"),
        None
    );
    let theirs = store
        .list_steps(&acme(), &run.id, None, &PageRequest::default())
        .await
        .expect("list_steps (acme)");
    assert_eq!(theirs.items, Vec::<StepRecord>::new());
}

/// A copy of `ours` in `acme`, claimed there at generation 1, with a started step 0; `None`
/// when the store keeps one tenant only.
async fn acme_twin_with_a_step(store: &impl Store, ours: &Run) -> Option<Run> {
    let mut theirs = ours.clone();
    theirs.tenant_id = acme();
    let put = store.put_run(&theirs).await;
    if unsupported(&put) {
        return None;
    }
    put.expect("put_run (acme)");
    let claim = match store
        .claim_run(
            &acme(),
            &theirs.id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await
        .expect("claim_run (acme)")
    {
        ClaimOutcome::Claimed(claim) => claim,
        other => panic!("the first acme claim was not taken: {other:?}"),
    };
    assert_eq!(claim.generation, 1, "the acme run saw the default claim");
    let began = store
        .begin_step(&acme(), &acme_step(&theirs, 0), &claim.fence())
        .await;
    if unsupported(&began) {
        return None;
    }
    began.expect("begin_step (acme)");
    Some(theirs)
}

fn acme_step(run: &Run, seq: u64) -> StepRecord {
    StepRecord::started(
        acme(),
        run.id.clone(),
        seq,
        StepKind::ModelCall { model: "m".into() },
        Timestamp::now(),
    )
}

/// A fence is checked in its tenant: a fence of a run in `default` writes nothing in the
/// journal of the run with the same id in `acme`, where the claim is at another
/// generation. Skipped when the store keeps one tenant only.
pub async fn journal_writes_stay_in_their_tenant(store: impl Store) {
    let Some((ours, claim)) = claimed_run(&store).await else {
        return;
    };
    let Some(theirs) = acme_twin_with_a_step(&store, &ours).await else {
        return;
    };
    // The default run moves to generation 2; the acme claim stays at 1.
    store
        .release_claim(&local(), &claim.fence())
        .await
        .expect("release_claim (default)");
    let ours_fence = match store
        .claim_run(&local(), &ours.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .expect("claim_run (default, again)")
    {
        ClaimOutcome::Claimed(claim) => {
            assert_eq!(claim.generation, 2, "the default run was not claimed again");
            claim.fence()
        }
        other => panic!("the default run was not claimed again: {other:?}"),
    };
    let mut finished = acme_step(&theirs, 0);
    finished.state = StepState::Cancelled;
    finished.finished_at = Some(Timestamp::now());
    assert_code(
        store
            .begin_step(&acme(), &acme_step(&theirs, 1), &ours_fence)
            .await,
        ErrorCode::Conflict,
        "begin_step (acme, default fence)",
    );
    assert_code(
        store
            .retry_step(&acme(), &theirs.id, 0, 1, &ours_fence)
            .await,
        ErrorCode::Conflict,
        "retry_step (acme, default fence)",
    );
    assert_code(
        store
            .finish_step(&acme(), &finished, &theirs, &ours_fence)
            .await,
        ErrorCode::Conflict,
        "finish_step (acme, default fence)",
    );
    let listed = store
        .list_steps(&acme(), &theirs.id, None, &PageRequest::default())
        .await
        .expect("list_steps (acme)")
        .items;
    assert_eq!(
        listed
            .iter()
            .map(|step| (step.seq, step.attempt, &step.state))
            .collect::<Vec<_>>(),
        vec![(0, 1, &StepState::Started)],
        "a default fence changed the acme journal"
    );
    assert_run_is(&store, &theirs).await;
    assert_eq!(seqs(&store, &ours.id, None).await, Vec::<u64>::new());
    assert_run_is(&store, &ours).await;
}

/// Asserts that the stored copy of `run` in its tenant is still `run`.
async fn assert_run_is(store: &impl Store, run: &Run) {
    assert_eq!(
        store
            .get_run(&run.tenant_id, &run.id)
            .await
            .expect("get_run")
            .as_ref(),
        Some(run),
        "a write in another tenant changed run `{}`",
        run.id
    );
}
