//! Conformance suite for [`TraceStore`] (RFC 0013).
//!
//! Every check writes to its own tenants (see [`unique_name`](crate::unique_name)), so the
//! suite passes on a shared, non-empty store. `prune` crosses tenants, so its check uses
//! span times in 1971 that no other check writes. A store whose `aggregate` answers
//! `unsupported` passes by skipping the aggregation checks; any other answer must equal
//! [`krusta_core::observe::aggregate`] over the same spans.

use krusta_core::ErrorCode;
use krusta_core::connector::{MAX_TRACE_SPANS, MAX_WRITE_SPANS, TraceStore};
use krusta_core::id::{RunId, TenantId};
use krusta_core::observe::{
    AggregateQuery, AttributeFilter, AttributeKey, Dimension, FilterOp, FilterText, Measure,
    NumericAgg, Percentile, ScalarValue, SpanFilter, StatusFilter, TimeRange, TraceFilter,
};
use krusta_core::page::PageRequest;
use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
use serde_json::{Value, json};

/// Runs every check against stores from `make`.
pub async fn run_all<S, F>(make: F)
where
    S: TraceStore,
    F: Fn() -> S,
{
    write_checks(&make).await;
    query_checks(&make).await;
}

async fn write_checks<S: TraceStore, F: Fn() -> S>(make: &F) {
    empty_write_is_accepted(make()).await;
    tenants_never_cross(make()).await;
    tenant_mismatch_is_internal(make()).await;
    write_limits_are_invalid_input(make()).await;
    rewrite_replaces_the_span(make()).await;
    batch_repeats_keep_the_last_copy(make()).await;
    full_trace_keeps_rewrites_and_drops_new_spans(make()).await;
    summary_spans_several_writes(make()).await;
    summary_reads_the_root_first(make()).await;
    summary_caps_run_ids(make()).await;
    prune_deletes_old_traces(make()).await;
}

async fn query_checks<S: TraceStore, F: Fn() -> S>(make: &F) {
    get_trace_orders_spans(make()).await;
    query_traces_pages_newest_first(make()).await;
    trace_filters_match(make()).await;
    attribute_filters_match(make()).await;
    query_spans_pages_and_filters(make()).await;
    broken_cursors_are_invalid_input(make()).await;
    non_finite_filter_is_invalid_input(make()).await;
    aggregate_matches_the_reference(make()).await;
    aggregate_groups_values_by_type(make()).await;
}

/// 2023-11-14, in nanoseconds: a fixed base so every backend sees the same times.
const BASE: u64 = 1_700_000_000_000_000_000;
const MS: u64 = 1_000_000;

fn tenant(check: &str) -> TenantId {
    TenantId::try_from(crate::unique_name(check)).expect("valid tenant id")
}

fn trace_id(n: u128) -> TraceId {
    TraceId::from_u128(n)
}

/// A span of trace `t`, id `id`, parent `parent`, starting `start_ms` after [`BASE`] and
/// lasting `len_ms`.
fn span(
    t: u128,
    id: u64,
    parent: Option<u64>,
    kind: SpanKind,
    start_ms: u64,
    len_ms: u64,
) -> SpanRecord {
    SpanRecord {
        trace_id: trace_id(t),
        span_id: SpanId::from_u64(id),
        parent_span_id: parent.map(SpanId::from_u64),
        name: format!("{}-{id}", kind.as_str()),
        kind,
        start_time_unix_nano: UnixNanos(BASE + start_ms * MS),
        end_time_unix_nano: UnixNanos(BASE + (start_ms + len_ms) * MS),
        status: SpanStatus::Ok,
        attributes: serde_json::Map::new(),
    }
}

fn with(mut span: SpanRecord, attributes: Value) -> SpanRecord {
    if let Value::Object(map) = attributes {
        span.attributes.extend(map);
    }
    span
}

fn failed(mut span: SpanRecord) -> SpanRecord {
    span.status = SpanStatus::Error {
        message: "boom".into(),
    };
    span
}

/// A run of trace `t` starting at `start_ms`: an agent root (1), a model call (2) with
/// tokens and a tool call (3), with the agent, model and run attributes.
fn run(t: u128, start_ms: u64, agent: &str, model: &str, tool_fails: bool) -> Vec<SpanRecord> {
    let run_id = format!("run_{t}");
    let common = json!({ attr::GEN_AI_AGENT_NAME: agent, attr::KRUSTA_RUN_ID: run_id });
    let root = with(
        span(t, 1, None, SpanKind::Agent, start_ms, 100),
        common.clone(),
    );
    let root = with(root, json!({ attr::GEN_AI_USAGE_INPUT_TOKENS: 99 }));
    let chat = with(
        span(t, 2, Some(1), SpanKind::Model, start_ms + 1, 40),
        common.clone(),
    );
    let chat = with(
        chat,
        json!({
            attr::GEN_AI_REQUEST_MODEL: model,
            attr::GEN_AI_USAGE_INPUT_TOKENS: 10,
            attr::GEN_AI_USAGE_OUTPUT_TOKENS: 4,
            "retries": 1,
            "region": "eu-west",
        }),
    );
    let tool = with(
        span(t, 3, Some(1), SpanKind::Tool, start_ms + 50, 20),
        common,
    );
    let tool = with(
        tool,
        json!({ attr::GEN_AI_TOOL_NAME: "search", "retries": "1" }),
    );
    let tool = if tool_fails { failed(tool) } else { tool };
    vec![root, chat, tool]
}

fn page(limit: u32) -> PageRequest {
    PageRequest::first(limit)
}

async fn write<S: TraceStore>(store: &S, tenant: &TenantId, spans: &[SpanRecord]) {
    store.write_spans(tenant, spans).await.expect("write_spans");
}

async fn traces<S: TraceStore>(store: &S, tenant: &TenantId, filter: &TraceFilter) -> Vec<TraceId> {
    let mut ids = Vec::new();
    let mut request = page(100);
    loop {
        let result = store
            .query_traces(tenant, filter, &request)
            .await
            .expect("query_traces");
        ids.extend(result.items.into_iter().map(|t| t.trace_id));
        assert!(ids.len() <= 100_000, "query_traces paging never ends");
        match result.next_cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => return ids,
        }
    }
}

fn code<T: std::fmt::Debug>(result: krusta_core::Result<T>) -> ErrorCode {
    result.expect_err("expected an error").code()
}

async fn empty_write_is_accepted<S: TraceStore>(store: S) {
    let tenant = tenant("ts-empty");
    write(&store, &tenant, &[]).await;
    assert_eq!(
        traces(&store, &tenant, &TraceFilter::default()).await,
        Vec::<TraceId>::new()
    );
}

async fn tenants_never_cross<S: TraceStore>(store: S) {
    let (a, b) = (tenant("ts-cross-a"), tenant("ts-cross-b"));
    write(&store, &a, &run(1, 0, "agent-a", "m", false)).await;
    write(&store, &b, &run(1, 1000, "agent-b", "m", false)).await;
    let read = |t: TenantId| {
        let store = &store;
        async move {
            store
                .get_trace(&t, &trace_id(1))
                .await
                .expect("get_trace")
                .expect("trace exists")
        }
    };
    let (ta, tb) = (read(a.clone()).await, read(b.clone()).await);
    assert!(
        ta.spans
            .iter()
            .all(|s| s.start_time_unix_nano.0 < BASE + 1000 * MS)
    );
    assert!(
        tb.spans
            .iter()
            .all(|s| s.start_time_unix_nano.0 >= BASE + 1000 * MS)
    );
    assert_eq!(traces(&store, &a, &TraceFilter::default()).await.len(), 1);
    let spans_a = store
        .query_spans(&a, &SpanFilter::default(), &page(100))
        .await
        .expect("query_spans");
    assert_eq!(spans_a.items.len(), 3, "spans of tenant a only");
    let other = tenant("ts-cross-c");
    assert!(
        store
            .get_trace(&other, &trace_id(1))
            .await
            .expect("get")
            .is_none()
    );
}

async fn tenant_mismatch_is_internal<S: TraceStore>(store: S) {
    let tenant = tenant("ts-mismatch");
    let mut spans = run(1, 0, "a", "m", false);
    spans[1]
        .attributes
        .insert(attr::KRUSTA_TENANT_ID.into(), json!("someone-else"));
    assert_eq!(
        code(store.write_spans(&tenant, &spans).await),
        ErrorCode::Internal
    );
    spans[1]
        .attributes
        .insert(attr::KRUSTA_TENANT_ID.into(), json!(42));
    assert_eq!(
        code(store.write_spans(&tenant, &spans).await),
        ErrorCode::Internal
    );
    assert!(
        store
            .get_trace(&tenant, &trace_id(1))
            .await
            .expect("get")
            .is_none(),
        "nothing written"
    );

    spans[1]
        .attributes
        .insert(attr::KRUSTA_TENANT_ID.into(), json!(tenant.as_str()));
    write(&store, &tenant, &spans).await;
}

async fn write_limits_are_invalid_input<S: TraceStore>(store: S) {
    let tenant = tenant("ts-limits");
    let too_many: Vec<SpanRecord> = (0..=MAX_WRITE_SPANS as u64)
        .map(|i| span(1, i + 1, Some(1), SpanKind::Custom, 0, 1))
        .collect();
    assert_eq!(
        code(store.write_spans(&tenant, &too_many).await),
        ErrorCode::InvalidInput
    );
    let mut late = span(2, 1, None, SpanKind::Custom, 0, 1);
    late.end_time_unix_nano = UnixNanos(u64::MAX);
    assert_eq!(
        code(store.write_spans(&tenant, &[late]).await),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        traces(&store, &tenant, &TraceFilter::default()).await,
        Vec::<TraceId>::new()
    );
}

async fn rewrite_replaces_the_span<S: TraceStore>(store: S) {
    let tenant = tenant("ts-rewrite");
    let spans = run(1, 0, "a", "m", false);
    write(&store, &tenant, &spans).await;
    let mut root = spans[0].clone();
    root.name = "renamed".into();
    root = failed(root);
    write(&store, &tenant, &[root]).await;
    let detail = store
        .get_trace(&tenant, &trace_id(1))
        .await
        .expect("get")
        .expect("trace");
    assert_eq!(detail.spans.len(), 3);
    assert_eq!(detail.spans[0].name, "renamed");
    let summary = store
        .query_traces(&tenant, &TraceFilter::default(), &page(10))
        .await
        .expect("query")
        .items
        .remove(0);
    assert_eq!(summary.name, "renamed");
    assert_eq!(summary.error_count, 1);
    assert!(matches!(summary.status, SpanStatus::Error { .. }));
}

/// A span repeated in one batch is stored once, as its last copy, whether the repeat is
/// next to the first copy or far from it; the same span id in another trace is another
/// span, and each trace is summarized from its own spans.
async fn batch_repeats_keep_the_last_copy<S: TraceStore>(store: S) {
    let tenant = tenant("ts-repeats");
    let mut spans = vec![span(1, 1, None, SpanKind::Agent, 0, 1_000)];
    spans.extend((2..=601).map(|id| span(1, id, Some(1), SpanKind::Custom, id, 1)));
    // A repeat next to its first copy (inside one chunk of a chunked write) and one at the
    // end of the batch.
    let mut near = span(1, 3, Some(1), SpanKind::Custom, 3, 1);
    near.name = "near".into();
    spans.insert(3, near);
    let mut last = span(1, 2, Some(1), SpanKind::Custom, 2, 1);
    last.name = "last".into();
    spans.push(span(2, 2, None, SpanKind::Agent, 0, 10));
    spans.push(last);
    write(&store, &tenant, &spans).await;
    let one = store
        .get_trace(&tenant, &trace_id(1))
        .await
        .expect("get")
        .expect("trace 1");
    assert_eq!(one.spans.len(), 601);
    let repeated: Vec<_> = one
        .spans
        .iter()
        .filter(|s| s.span_id == SpanId::from_u64(2))
        .collect();
    assert_eq!(repeated.len(), 1);
    assert_eq!(repeated[0].name, "last");
    assert!(one.spans.iter().any(|s| s.name == "near"));
    let two = store
        .get_trace(&tenant, &trace_id(2))
        .await
        .expect("get")
        .expect("trace 2");
    assert_eq!(two.spans.len(), 1);
    assert_eq!(two.spans[0].kind, SpanKind::Agent);
    // Each trace of the batch is summarized from its own spans.
    let mut counts: Vec<_> = store
        .query_traces(&tenant, &TraceFilter::default(), &page(10))
        .await
        .expect("query")
        .items
        .into_iter()
        .map(|s| (s.trace_id, s.span_count))
        .collect();
    counts.sort();
    assert_eq!(counts, [(trace_id(1), 601), (trace_id(2), 1)]);
}

/// A full trace still takes rewrites of its spans (and stays complete), but drops new
/// spans, even when the batch repeats them, and is then marked truncated.
async fn full_trace_keeps_rewrites_and_drops_new_spans<S: TraceStore>(store: S) {
    let tenant = tenant("ts-full");
    let cap = u64::try_from(MAX_TRACE_SPANS).expect("cap fits u64");
    let mut spans = vec![span(1, 1, None, SpanKind::Agent, 0, 1_000)];
    spans.extend((2..cap).map(|id| span(1, id, Some(1), SpanKind::Custom, 1, 1)));
    write(&store, &tenant, &spans).await;
    let renamed = |id: u64, name: &str| {
        let mut span = span(1, id, Some(1), SpanKind::Custom, 1, 1);
        span.name = name.into();
        span
    };
    // One slot left: X takes it, Y does not fit; their repeats follow their first copy.
    let (x, y) = (cap, cap + 1);
    write(
        &store,
        &tenant,
        &[
            renamed(x, "x"),
            renamed(y, "y"),
            renamed(x, "x2"),
            renamed(y, "y2"),
        ],
    )
    .await;
    let detail = store
        .get_trace(&tenant, &trace_id(1))
        .await
        .expect("get")
        .expect("trace");
    assert_eq!(detail.spans.len(), MAX_TRACE_SPANS);
    assert!(detail.truncated);
    let names: Vec<_> = detail
        .spans
        .iter()
        .filter(|s| s.span_id == SpanId::from_u64(x) || s.span_id == SpanId::from_u64(y))
        .map(|s| s.name.as_str())
        .collect();
    assert_eq!(names, ["x2"]);
    let summary = store
        .query_traces(&tenant, &TraceFilter::default(), &page(10))
        .await
        .expect("query")
        .items
        .remove(0);
    assert_eq!(
        summary.span_count,
        u32::try_from(MAX_TRACE_SPANS).expect("fits")
    );

    // A full trace that never dropped a span is not truncated by a rewrite.
    let mut full = vec![span(2, 1, None, SpanKind::Agent, 0, 1_000)];
    full.extend((2..=cap).map(|id| span(2, id, Some(1), SpanKind::Custom, 1, 1)));
    write(&store, &tenant, &full).await;
    let mut rewrite = span(2, 5, Some(1), SpanKind::Custom, 1, 1);
    rewrite.name = "rewritten".into();
    write(&store, &tenant, &[rewrite]).await;
    let detail = store
        .get_trace(&tenant, &trace_id(2))
        .await
        .expect("get")
        .expect("trace");
    assert_eq!(detail.spans.len(), MAX_TRACE_SPANS);
    assert!(!detail.truncated);
    assert!(detail.spans.iter().any(|s| s.name == "rewritten"));
}

async fn summary_spans_several_writes<S: TraceStore>(store: S) {
    let tenant = tenant("ts-summary");
    let mut spans = run(1, 0, "support", "m", true);
    spans[0]
        .attributes
        .insert(attr::GEN_AI_CONVERSATION_ID.into(), json!("thr_1"));
    // Children first, the root in a second write, as a cancelled run's late spans.
    write(&store, &tenant, &spans[1..]).await;
    write(&store, &tenant, &spans[..1]).await;
    let summaries = store
        .query_traces(&tenant, &TraceFilter::default(), &page(10))
        .await
        .expect("query");
    let summary = &summaries.items[0];
    assert_eq!(
        summary.name, "agent-1",
        "the span without a parent is the root"
    );
    assert_eq!(summary.start_time_unix_nano, spans[0].start_time_unix_nano);
    assert_eq!(summary.span_count, 3);
    assert_eq!(summary.error_count, 1);
    assert_eq!(
        summary
            .agent_id
            .as_ref()
            .map(krusta_core::id::AgentId::as_str),
        Some("support")
    );
    assert_eq!(summary.run_id.as_ref().map(RunId::as_str), Some("run_1"));
    assert_eq!(summary.run_ids.len(), 1);
    assert!(summary.run_ids_complete);
    assert_eq!(
        summary
            .thread_id
            .as_ref()
            .map(krusta_core::id::ThreadId::as_str),
        Some("thr_1")
    );
    assert_eq!(
        summary.input_tokens, 10,
        "model spans only, not the agent's total"
    );
    assert_eq!(summary.output_tokens, 4);
}

async fn summary_reads_the_root_first<S: TraceStore>(store: S) {
    let tenant = tenant("ts-summary-root");
    // The root carries an invalid agent name and no thread; a child carries both.
    let root = with(
        span(1, 1, None, SpanKind::Agent, 0, 100),
        json!({ attr::GEN_AI_AGENT_NAME: "" }),
    );
    let child = with(
        span(1, 2, Some(1), SpanKind::Model, 1, 10),
        json!({
            attr::GEN_AI_AGENT_NAME: "helper",
            attr::GEN_AI_CONVERSATION_ID: "thr_child",
            attr::KRUSTA_RUN_ID: "run_child",
        }),
    );
    let later = with(
        span(1, 3, Some(1), SpanKind::Tool, 5, 10),
        json!({ attr::KRUSTA_RUN_ID: "run_later" }),
    );
    // A second span without a parent, written later but starting at the same time: the
    // first written stays the root.
    let twin_root = span(1, 4, None, SpanKind::Custom, 0, 1);
    write(&store, &tenant, &[root, later, child, twin_root]).await;
    let summary = store
        .query_traces(&tenant, &TraceFilter::default(), &page(1))
        .await
        .expect("query")
        .items
        .remove(0);
    assert_eq!(summary.name, "agent-1", "the first root written wins a tie");
    assert_eq!(
        summary
            .agent_id
            .as_ref()
            .map(krusta_core::id::AgentId::as_str),
        Some("helper"),
        "falls back to the earliest span with a valid agent"
    );
    assert_eq!(
        summary.thread_id, None,
        "the thread comes from the root only"
    );
    assert_eq!(
        summary.run_id.as_ref().map(RunId::as_str),
        Some("run_child"),
        "falls back to the earliest span with a run"
    );
    let runs: Vec<_> = summary.run_ids.iter().map(RunId::as_str).collect();
    assert_eq!(runs, ["run_child", "run_later"], "by start time");
}

async fn summary_caps_run_ids<S: TraceStore>(store: S) {
    let tenant = tenant("ts-run-ids");
    let mut spans = vec![span(1, 1, None, SpanKind::Agent, 0, 1000)];
    for i in 0..70_u64 {
        let child = span(1, i + 2, Some(1), SpanKind::Agent, i + 1, 1);
        spans.push(with(
            child,
            json!({ attr::KRUSTA_RUN_ID: format!("run_{i}") }),
        ));
    }
    write(&store, &tenant, &spans).await;
    let summary = store
        .query_traces(&tenant, &TraceFilter::default(), &page(1))
        .await
        .expect("query")
        .items
        .remove(0);
    assert_eq!(summary.run_ids.len(), krusta_core::api::MAX_SUMMARY_RUN_IDS);
    assert!(!summary.run_ids_complete);

    let bad = with(
        span(2, 1, None, SpanKind::Agent, 0, 1),
        json!({ attr::KRUSTA_RUN_ID: "" }),
    );
    write(&store, &tenant, &[bad]).await;
    let filter = TraceFilter {
        root: SpanFilter {
            trace_id: Some(trace_id(2)),
            ..SpanFilter::default()
        },
        has_span: None,
    };
    let summary = store
        .query_traces(&tenant, &filter, &page(1))
        .await
        .expect("query")
        .items
        .remove(0);
    assert!(
        !summary.run_ids_complete,
        "an invalid run id makes the list incomplete"
    );
}

async fn get_trace_orders_spans<S: TraceStore>(store: S) {
    let tenant = tenant("ts-order");
    let mut spans = run(1, 0, "a", "m", false);
    spans.reverse();
    write(&store, &tenant, &spans).await;
    let detail = store
        .get_trace(&tenant, &trace_id(1))
        .await
        .expect("get")
        .expect("trace");
    let starts: Vec<_> = detail
        .spans
        .iter()
        .map(|s| s.start_time_unix_nano)
        .collect();
    let mut sorted = starts.clone();
    sorted.sort();
    assert_eq!(starts, sorted);
    assert!(!detail.truncated);
    assert!(
        store
            .get_trace(&tenant, &trace_id(9))
            .await
            .expect("get")
            .is_none()
    );
}

async fn query_traces_pages_newest_first<S: TraceStore>(store: S) {
    let tenant = tenant("ts-pages");
    for t in 1..=5_u128 {
        // Traces 4 and 5 start together, so the id breaks the tie.
        let start = [0, 10, 20, 30, 30][usize::try_from(t - 1).unwrap_or(0)];
        write(&store, &tenant, &run(t, start, "a", "m", false)).await;
    }
    let mut seen = Vec::new();
    // One trace per page, so the tie between traces 4 and 5 straddles a page boundary.
    let mut request = page(1);
    loop {
        let result = store
            .query_traces(&tenant, &TraceFilter::default(), &request)
            .await
            .expect("query");
        assert!(result.items.len() <= 1);
        seen.extend(result.items.into_iter().map(|t| t.trace_id));
        assert!(seen.len() <= 10, "query_traces paging never ends");
        // A trace written between two pages must not shift the next one.
        if seen.len() == 1 {
            write(&store, &tenant, &run(6, 100, "a", "m", false)).await;
        }
        match result.next_cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => break,
        }
    }
    let expected: Vec<_> = [4, 5, 3, 2, 1].into_iter().map(trace_id).collect();
    assert_eq!(seen, expected);
}

fn attribute(key: &str, op: FilterOp) -> AttributeFilter {
    AttributeFilter {
        key: AttributeKey::try_from(key).expect("valid key"),
        op,
    }
}

fn text(value: &str) -> FilterText {
    FilterText::try_from(value).expect("valid text")
}

fn root(filter: SpanFilter) -> TraceFilter {
    TraceFilter {
        root: filter,
        has_span: None,
    }
}

fn attributes(list: Vec<AttributeFilter>) -> SpanFilter {
    SpanFilter {
        attributes: list.try_into().expect("few attribute filters"),
        ..SpanFilter::default()
    }
}

async fn trace_filters_match<S: TraceStore>(store: S) {
    let tenant = tenant("ts-filters");
    write(&store, &tenant, &run(1, 0, "support", "small", false)).await;
    write(&store, &tenant, &run(2, 1000, "billing", "large", true)).await;
    let ids = |v: &[u128]| v.iter().copied().map(trace_id).collect::<Vec<_>>();

    let by_agent = root(SpanFilter {
        agent_id: Some("billing".try_into().expect("agent id")),
        ..SpanFilter::default()
    });
    assert_eq!(traces(&store, &tenant, &by_agent).await, ids(&[2]));

    let failed_tool = TraceFilter {
        root: SpanFilter::default(),
        has_span: Some(SpanFilter {
            kinds: vec![SpanKind::Tool],
            status: Some(StatusFilter::Error),
            ..SpanFilter::default()
        }),
    };
    assert_eq!(traces(&store, &tenant, &failed_tool).await, ids(&[2]));

    let by_time = root(SpanFilter {
        time: TimeRange::new(Some(UnixNanos(BASE + 500 * MS)), None).expect("range"),
        ..SpanFilter::default()
    });
    assert_eq!(traces(&store, &tenant, &by_time).await, ids(&[2]));

    // Root conditions look at the root span only: the model is on a child span.
    let model_on_root = root(SpanFilter {
        model: Some(text("large")),
        ..SpanFilter::default()
    });
    assert_eq!(
        traces(&store, &tenant, &model_on_root).await,
        Vec::<TraceId>::new()
    );
    let model_anywhere = TraceFilter {
        root: SpanFilter::default(),
        has_span: Some(SpanFilter {
            model: Some(text("large")),
            ..SpanFilter::default()
        }),
    };
    assert_eq!(traces(&store, &tenant, &model_anywhere).await, ids(&[2]));
}

/// Span filters and how many spans of two [`run`]s each matches. "retries" is the number
/// 1 on model spans and the string "1" on tool spans, so comparisons must be type-strict.
fn attribute_cases() -> Vec<(&'static str, SpanFilter, usize)> {
    let number = ScalarValue::Number(1.into());
    let one = |key: &str, op| attributes(vec![attribute(key, op)]);
    let in_values = vec![ScalarValue::String(text("small")), ScalarValue::Bool(true)];
    vec![
        (
            "eq number",
            one(
                "retries",
                FilterOp::Eq {
                    value: number.clone(),
                },
            ),
            2,
        ),
        (
            "eq number written as a float",
            one(
                "retries",
                FilterOp::Eq {
                    value: ScalarValue::Number(serde_json::Number::from_f64(1.0).expect("finite")),
                },
            ),
            2,
        ),
        (
            "eq string",
            one(
                "retries",
                FilterOp::Eq {
                    value: ScalarValue::String(text("1")),
                },
            ),
            2,
        ),
        (
            "gte reads numbers only",
            one("retries", FilterOp::Gte { value: 1.0 }),
            2,
        ),
        (
            "ne is present and different",
            one("retries", FilterOp::Ne { value: number }),
            2,
        ),
        ("missing", one("retries", FilterOp::Missing), 2),
        (
            "contains",
            one("region", FilterOp::Contains { text: text("west") }),
            2,
        ),
        (
            "contains has no wildcards",
            one("region", FilterOp::Contains { text: text("%") }),
            0,
        ),
        (
            "in",
            one(
                attr::GEN_AI_REQUEST_MODEL,
                FilterOp::In {
                    values: in_values.try_into().expect("bounded"),
                },
            ),
            1,
        ),
        (
            "min duration: the two 100 ms agent spans",
            SpanFilter {
                min_duration_nano: Some(krusta_core::observe::DurationNanos(41 * MS)),
                ..SpanFilter::default()
            },
            2,
        ),
    ]
}

async fn attribute_filters_match<S: TraceStore>(store: S) {
    let tenant = tenant("ts-attributes");
    write(&store, &tenant, &run(1, 0, "support", "small", false)).await;
    write(&store, &tenant, &run(2, 1000, "billing", "large", true)).await;
    for (case, filter, expected) in attribute_cases() {
        let found = store
            .query_spans(&tenant, &filter, &page(100))
            .await
            .expect("query_spans")
            .items
            .len();
        assert_eq!(found, expected, "{case}");
    }
}

async fn query_spans_pages_and_filters<S: TraceStore>(store: S) {
    let tenant = tenant("ts-spans");
    // Both runs start together, and span 4 starts with span 2 of the same trace, so ties
    // on start (by trace id, then span id) straddle the one-span pages.
    write(&store, &tenant, &run(1, 0, "a", "m", false)).await;
    let twin = span(1, 4, Some(1), SpanKind::Custom, 1, 5);
    write(&store, &tenant, &[twin]).await;
    write(&store, &tenant, &run(2, 0, "a", "m", false)).await;
    let mut seen = Vec::new();
    let mut request = page(1);
    loop {
        let result = store
            .query_spans(&tenant, &SpanFilter::default(), &request)
            .await
            .expect("query_spans");
        seen.extend(result.items);
        assert!(seen.len() <= 100, "query_spans paging never ends");
        match result.next_cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen.len(), 7);
    let keys: Vec<_> = seen
        .iter()
        .map(|s| {
            (
                std::cmp::Reverse(s.start_time_unix_nano),
                s.trace_id.clone(),
                s.span_id.clone(),
            )
        })
        .collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted, "newest first, then trace id and span id");

    let models = store
        .query_spans(
            &tenant,
            &SpanFilter {
                kinds: vec![SpanKind::Model],
                ..SpanFilter::default()
            },
            &page(10),
        )
        .await
        .expect("query_spans");
    assert_eq!(models.items.len(), 2);
    assert!(models.items.iter().all(|s| s.kind == SpanKind::Model));
}

async fn broken_cursors_are_invalid_input<S: TraceStore>(store: S) {
    let tenant = tenant("ts-cursor");
    write(&store, &tenant, &run(1, 0, "a", "m", false)).await;
    write(&store, &tenant, &run(2, 10, "a", "m", false)).await;
    let trace_cursor = store
        .query_traces(&tenant, &TraceFilter::default(), &page(1))
        .await
        .expect("query")
        .next_cursor
        .expect("a second page");
    let span_page = PageRequest {
        cursor: Some(trace_cursor),
        ..page(10)
    };
    assert_eq!(
        code(
            store
                .query_spans(&tenant, &SpanFilter::default(), &span_page)
                .await
        ),
        ErrorCode::InvalidInput,
        "a trace cursor given to query_spans"
    );
    let garbage = PageRequest {
        cursor: Some("not a cursor".into()),
        ..page(10)
    };
    assert_eq!(
        code(
            store
                .query_traces(&tenant, &TraceFilter::default(), &garbage)
                .await
        ),
        ErrorCode::InvalidInput
    );
}

async fn non_finite_filter_is_invalid_input<S: TraceStore>(store: S) {
    let tenant = tenant("ts-nan");
    let filter = attributes(vec![attribute("x", FilterOp::Gt { value: f64::NAN })]);
    assert_eq!(
        code(store.query_spans(&tenant, &filter, &page(10)).await),
        ErrorCode::InvalidInput
    );
}

/// Rows with ties on the first measure in a canonical order: the contract leaves the
/// order of tied groups to the backend.
fn tie_insensitive(
    mut result: krusta_core::observe::AggregateResult,
) -> krusta_core::observe::AggregateResult {
    result.rows.sort_by(|a, b| {
        let first = |r: &krusta_core::observe::AggregateRow| r.values.first().copied().flatten();
        a.bucket_start_ms
            .cmp(&b.bucket_start_ms)
            .then_with(|| {
                first(b)
                    .unwrap_or(f64::NEG_INFINITY)
                    .total_cmp(&first(a).unwrap_or(f64::NEG_INFINITY))
            })
            .then_with(|| {
                serde_json::to_string(&a.group)
                    .unwrap_or_default()
                    .cmp(&serde_json::to_string(&b.group).unwrap_or_default())
            })
    });
    result
}

/// Aggregations over `time` that cover grouping, percentiles, buckets and the limit.
fn aggregate_queries(time: TimeRange) -> Vec<AggregateQuery> {
    let p95 = NumericAgg::Percentile {
        p: Percentile::try_from(95).expect("percentile"),
    };
    vec![
        AggregateQuery::new(time, vec![Measure::Count, Measure::ErrorCount]).expect("query"),
        AggregateQuery::new(
            time,
            vec![
                Measure::InputTokens {
                    agg: NumericAgg::Sum,
                },
                Measure::Duration { agg: p95 },
                Measure::Duration {
                    agg: NumericAgg::Avg,
                },
            ],
        )
        .expect("query")
        .with_group_by(vec![Dimension::Model])
        .expect("group"),
        AggregateQuery::new(time, vec![Measure::Count])
            .expect("query")
            .with_group_by(vec![Dimension::Kind, Dimension::Status])
            .expect("group")
            .with_bucket_ms(Some(3_600_000))
            .expect("buckets"),
        AggregateQuery::new(time, vec![Measure::Count])
            .expect("query")
            .with_group_by(vec![Dimension::Attribute {
                key: AttributeKey::try_from("retries").expect("key"),
            }])
            .expect("group"),
        AggregateQuery::new(time, vec![Measure::Count])
            .expect("query")
            .with_group_by(vec![Dimension::Model])
            .expect("group")
            .with_limit(Some(1))
            .expect("limit"),
    ]
    .into_iter()
    .chain(more_aggregate_queries(time))
    .collect()
}

/// Percentile ranks, measures that skip spans, `null` group parts, and buckets under a
/// limit.
fn more_aggregate_queries(time: TimeRange) -> Vec<AggregateQuery> {
    vec![
        // Nearest rank over 18 durations, six each of 20, 40 and 100 ms: p34 is the 7th
        // value (40 ms) and p67 the 13th (100 ms); a rank off by one gives 20 and 40.
        AggregateQuery::new(
            time,
            vec![
                Measure::Duration { agg: pct(34) },
                Measure::Duration { agg: pct(67) },
                Measure::Duration {
                    agg: NumericAgg::Min,
                },
                Measure::Duration {
                    agg: NumericAgg::Max,
                },
            ],
        )
        .expect("query"),
        // `retries` is a number on model spans and a string on tool spans: only numbers
        // count. Tokens count on model spans only.
        AggregateQuery::new(
            time,
            vec![
                Measure::Attribute {
                    key: key("retries"),
                    agg: NumericAgg::Sum,
                },
                Measure::OutputTokens {
                    agg: NumericAgg::Max,
                },
            ],
        )
        .expect("query")
        .with_group_by(vec![Dimension::Status, Dimension::Name])
        .expect("group"),
        // Three dimensions, most spans missing some of them (`null` parts).
        AggregateQuery::new(time, vec![Measure::Count])
            .expect("query")
            .with_group_by(vec![
                Dimension::Model,
                Dimension::Tool,
                Dimension::Attribute { key: key("region") },
            ])
            .expect("group"),
        // The top two groups over the range by p67, then split into hours.
        AggregateQuery::new(
            time,
            vec![Measure::Duration { agg: pct(67) }, Measure::Count],
        )
        .expect("query")
        .with_group_by(vec![Dimension::Agent, Dimension::Kind])
        .expect("group")
        .with_bucket_ms(Some(3_600_000))
        .expect("buckets")
        .with_limit(Some(2))
        .expect("limit"),
    ]
}

fn pct(p: u8) -> NumericAgg {
    NumericAgg::Percentile {
        p: Percentile::try_from(p).expect("percentile"),
    }
}

fn key(name: &str) -> AttributeKey {
    AttributeKey::try_from(name).expect("key")
}

async fn aggregate_matches_the_reference<S: TraceStore>(store: S) {
    let tenant = tenant("ts-aggregate");
    let mut spans = Vec::new();
    for t in 1..=6_u128 {
        let start = u64::try_from(t).unwrap_or(0) * 20 * 60 * 1000; // every 20 minutes
        // Four small runs and two large ones, so the top group under a limit is not a tie.
        let model = if t % 3 == 0 { "large" } else { "small" };
        spans.extend(run(t, start, "support", model, t % 3 == 0));
    }
    write(&store, &tenant, &spans).await;
    let time = TimeRange::new(
        Some(UnixNanos(BASE)),
        Some(UnixNanos(BASE + 3 * 3_600_000 * MS)),
    )
    .expect("range");
    let queries = aggregate_queries(time);
    for query in &queries {
        let answer = match store.aggregate(&tenant, query).await {
            Err(err) if err.code() == ErrorCode::Unsupported => return,
            other => other.expect("aggregate"),
        };
        let expected = krusta_core::observe::aggregate(&spans, query);
        assert_eq!(
            tie_insensitive(answer),
            tie_insensitive(expected),
            "{query:?}"
        );
    }
}

/// Groups are values of one JSON type: `1` and `1.0` are one group, `"1"` another, and
/// so are integers an `f64` cannot tell apart; strings that look like type tags stay
/// strings, and objects, arrays and `null` group as `null`. Another tenant's spans never
/// count, a filter applies, and an empty range gives no rows.
async fn aggregate_groups_values_by_type<S: TraceStore>(store: S) {
    let tenant = tenant("ts-aggregate-types");
    let values = [
        json!(1),
        json!(1.0),
        json!("1"),
        json!(true),
        json!(false),
        Value::Null,
        json!({ "a": 1 }),
        json!([1]),
        json!("s:x"),
        json!("n:1"),
        json!(9_007_199_254_740_992_u64),
        json!(9_007_199_254_740_993_u64),
        json!(-0.0),
        json!(0.0),
        json!(0.1),
    ];
    // Ten more `null`s make 25 spans, for the percentile ranks below.
    let spans: Vec<SpanRecord> = values
        .into_iter()
        .chain(std::iter::repeat_n(Value::Null, 10))
        .zip(1_u64..)
        .map(|(value, id)| {
            let kind = if id % 2 == 0 {
                SpanKind::Custom
            } else {
                SpanKind::Tool
            };
            with(span(1, id, None, kind, id, id), json!({ "v": value }))
        })
        .collect();
    write(&store, &tenant, &spans).await;
    write(&store, &self::tenant("ts-aggregate-noise"), &spans).await;
    let time = TimeRange::new(
        Some(UnixNanos(BASE)),
        Some(UnixNanos(BASE + 3_600_000 * MS)),
    )
    .expect("range");
    let queries = value_type_queries(time);
    for query in &queries {
        let answer = match store.aggregate(&tenant, query).await {
            Err(err) if err.code() == ErrorCode::Unsupported => return,
            other => other.expect("aggregate"),
        };
        let expected = krusta_core::observe::aggregate(&spans, query);
        assert_eq!(
            tie_insensitive(answer),
            tie_insensitive(expected),
            "{query:?}"
        );
    }
}

/// Groups by a value of every JSON type, with and without a filter and on an empty
/// range, and percentile ranks that need rounding up.
fn value_type_queries(time: TimeRange) -> Vec<AggregateQuery> {
    let by_v = |time| {
        AggregateQuery::new(
            time,
            vec![
                Measure::Count,
                Measure::Duration {
                    agg: NumericAgg::Max,
                },
            ],
        )
        .expect("query")
        .with_group_by(vec![Dimension::Attribute { key: key("v") }])
        .expect("group")
    };
    let tools = SpanFilter {
        kinds: vec![SpanKind::Tool],
        ..SpanFilter::default()
    };
    let empty =
        TimeRange::new(Some(UnixNanos(BASE - 10 * MS)), Some(UnixNanos(BASE))).expect("range");
    // 25 spans lasting 1, 2, ... 25 ms; 13 of them (the odd ones) are tool spans. p77 of
    // the tools is rank ceil(10.01) = 11 (21 ms): a rank that rounds 10.01 down gives
    // 19 ms. p28 and p56 of all 25 are ranks 7 and 14, where `percentile_disc` (a `float8`
    // fraction, so 0.28 * 25 lands just above 7) gives ranks 8 and 15.
    let ranks = |time, group_by| {
        AggregateQuery::new(
            time,
            vec![
                Measure::Duration { agg: pct(77) },
                Measure::Duration { agg: pct(28) },
                Measure::Duration { agg: pct(56) },
            ],
        )
        .expect("query")
        .with_group_by(group_by)
        .expect("group")
    };
    vec![
        by_v(time),
        by_v(time).with_filter(tools).expect("filter"),
        by_v(empty),
        ranks(time, vec![Dimension::Kind]),
        ranks(time, Vec::new()),
    ]
}

/// Writes three runs moved to `old_base` and returns their trace ids.
async fn write_old_traces<S: TraceStore>(
    store: &S,
    tenant: &TenantId,
    old_base: u64,
) -> Vec<TraceId> {
    let mut ids = Vec::new();
    for t in 1..=3_u128 {
        let mut spans = run(t, 0, "a", "m", false);
        for s in &mut spans {
            s.start_time_unix_nano = UnixNanos(s.start_time_unix_nano.0 - BASE + old_base);
            s.end_time_unix_nano = UnixNanos(s.end_time_unix_nano.0 - BASE + old_base);
        }
        write(store, tenant, &spans).await;
        ids.push(trace_id(t));
    }
    ids
}

async fn prune_deletes_old_traces<S: TraceStore>(store: S) {
    let tenant = tenant("ts-prune");
    // 1971: only this check writes spans that old.
    let old_base = 31_536_000_u64 * 1_000_000_000;
    let old_ids = write_old_traces(&store, &tenant, old_base).await;
    write(&store, &tenant, &run(4, 0, "a", "m", false)).await;
    assert_eq!(
        code(store.prune(UnixNanos(old_base + 3_600_000 * MS), 0).await),
        ErrorCode::InvalidInput
    );

    let before = UnixNanos(old_base + 3_600_000 * MS);
    let first = store.prune(before, 1).await.expect("prune");
    // At most `limit`; another run of this check on a shared store may have pruned first.
    assert!(first <= 1, "at most limit traces");
    while store.prune(before, 1000).await.expect("prune") == 1000 {}
    for id in &old_ids {
        assert!(store.get_trace(&tenant, id).await.expect("get").is_none());
    }
    assert!(
        store
            .get_trace(&tenant, &trace_id(4))
            .await
            .expect("get")
            .is_some(),
        "recent traces stay"
    );
}
