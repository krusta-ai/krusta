//! Who may see what: threads, resources and traces belong to the caller that created
//! them (RFC 0006, "Ownership"). Anything owned by another caller answers like an unknown
//! id, so its existence is not revealed.

use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::connector::{Store, Thread};
use krusta_core::id::{ResourceId, RunId, ThreadId};
use krusta_core::owner::Owner;
use krusta_core::page::{Page, PageRequest};
use krusta_core::runner::RequestContext;
use krusta_core::trace::attr;
use krusta_core::{Error, ErrorCode, Result};

use crate::runs::RunManager;
use crate::traces::TraceQuery;

/// The thread `id` if `caller` owns it; another caller's thread is `None`, like an unknown
/// one.
pub(crate) async fn owned_thread(
    store: &dyn Store,
    id: &ThreadId,
    caller: &RequestContext,
) -> Result<Option<Thread>> {
    Ok(store
        .get_thread(id)
        .await?
        .filter(|thread| Owner::owns(thread.owner.as_ref(), caller)))
}

/// Fails with `not_found` unless `caller` may use `resource`: a resource belongs to the
/// owner of its threads, and a resource without threads is free to claim.
///
/// Every thread of a resource has the same owner (checked before each thread is created),
/// so the newest thread decides.
pub(crate) async fn check_resource(
    store: &dyn Store,
    resource: &ResourceId,
    caller: &RequestContext,
) -> Result<()> {
    let newest = store.list_threads(resource, &PageRequest::first(1)).await?;
    match newest.items.first() {
        Some(thread) if !Owner::owns(thread.owner.as_ref(), caller) => {
            Err(Error::not_found("resource", resource))
        }
        _ => Ok(()),
    }
}

/// The threads of `resource` that `caller` may see: an empty page for another caller's
/// resource.
pub(crate) async fn list_owned_threads(
    store: &dyn Store,
    resource: &ResourceId,
    page: &PageRequest,
    caller: &RequestContext,
) -> Result<Page<Thread>> {
    match check_resource(store, resource, caller).await {
        Ok(()) => {}
        // Another caller's resource lists nothing; store failures stay errors.
        Err(err) if err.code() == ErrorCode::NotFound => {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        Err(err) => return Err(err),
    }
    let mut threads = store.list_threads(resource, page).await?;
    // Defence in depth: threads created before owners were recorded have none.
    threads
        .items
        .retain(|thread| Owner::owns(thread.owner.as_ref(), caller));
    Ok(threads)
}

/// The run ids named by `krusta.run.id` attributes in `trace`'s spans. An attribute that
/// is not a valid run id is kept as `None`, which nobody owns.
fn trace_runs(trace: &TraceDetail) -> Vec<Option<RunId>> {
    trace
        .spans
        .iter()
        .filter_map(|span| span.attributes.get(attr::KRUSTA_RUN_ID))
        .map(|value| value.as_str().and_then(|id| RunId::try_from(id).ok()))
        .collect()
}

/// Whether `caller` may see `trace`: it owns every run the trace names (a run that cannot
/// be read back counts as not owned). A trace that names no run is visible only to callers
/// without user and tenant.
async fn may_see_trace(
    runs: &RunManager,
    trace: &TraceDetail,
    caller: &RequestContext,
) -> Result<bool> {
    let named = trace_runs(trace);
    if named.is_empty() {
        return Ok(Owner::of(caller).is_none());
    }
    for run_id in named {
        let Some(run_id) = run_id else {
            return Ok(false);
        };
        if runs.get(&run_id, caller).await?.is_none() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Keeps the traces of `page` that `caller` may see, reading each one from `traces`. The
/// page can then hold fewer than `limit` items; `next_cursor` still continues the listing.
pub(crate) async fn filter_traces(
    runs: &RunManager,
    traces: &dyn TraceQuery,
    mut page: Page<TraceSummary>,
    caller: &RequestContext,
) -> Result<Page<TraceSummary>> {
    let mut visible = Vec::with_capacity(page.items.len());
    for summary in page.items {
        let Some(trace) = traces.get_trace(&summary.trace_id).await? else {
            continue;
        };
        if may_see_trace(runs, &trace, caller).await? {
            visible.push(summary);
        }
    }
    page.items = visible;
    Ok(page)
}

/// The trace if `caller` may see it, else `None`.
pub(crate) async fn owned_trace(
    runs: &RunManager,
    trace: TraceDetail,
    caller: &RequestContext,
) -> Result<Option<TraceDetail>> {
    Ok(may_see_trace(runs, &trace, caller).await?.then_some(trace))
}
