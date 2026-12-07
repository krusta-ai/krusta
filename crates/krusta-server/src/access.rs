//! Who may see what: runs, threads and traces belong to the caller that created them
//! (RFC 0006, "Ownership"). Anything owned by another caller answers like an unknown
//! id, so its existence is not revealed.

use krusta_core::Result;
use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::connector::{Store, Thread, ThreadFilter};
use krusta_core::id::{ResourceId, RunId, TenantId, ThreadId};
use krusta_core::page::{Page, PageRequest};
use krusta_core::runner::RequestContext;
use krusta_core::trace::attr;

use crate::runs::RunManager;
use crate::scoped::Scoped;
use crate::traces::TraceQuery;

/// The thread `id` in `store`'s tenant (the caller's) if `caller` owns it; another
/// caller's thread is `None`, like an unknown one.
pub(crate) async fn owned_thread(
    store: &Scoped<'_, dyn Store>,
    id: &ThreadId,
    caller: &RequestContext,
) -> Result<Option<Thread>> {
    Ok(store
        .get_thread(id)
        .await?
        .filter(|thread| caller.caller.owns(&thread.tenant_id, thread.owner.as_ref())))
}

/// The threads of `resource` in `store`'s tenant (the caller's) that `caller` owns. A
/// resource id is scoped by its owner (RFC 0006, "Resources"), so the store lists the
/// caller's resource ([`ThreadFilter`] with the caller's key) and pages are full. A caller
/// without a principal (authentication off) lists the resource with no owner; one whose
/// subject has no key owns nothing and gets an empty page.
pub(crate) async fn list_owned_threads(
    store: &Scoped<'_, dyn Store>,
    resource: &ResourceId,
    page: &PageRequest,
    caller: &RequestContext,
) -> Result<Page<Thread>> {
    let owner = match &caller.caller.principal {
        None => None,
        Some(principal) => match principal.key() {
            Some(key) => Some(key),
            None => {
                return Ok(Page {
                    items: Vec::new(),
                    next_cursor: None,
                });
            }
        },
    };
    let filter = ThreadFilter::resource(resource.clone()).owned_by(owner);
    let mut threads = store.list_threads(&filter, page).await?;
    // The store already filtered by owner; checking again keeps a store that ignores the
    // filter from showing another caller's thread.
    threads
        .items
        .retain(|thread| caller.caller.owns(&thread.tenant_id, thread.owner.as_ref()));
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

/// Whether every span of `trace` is in `tenant`: its `krusta.tenant.id` attribute, or
/// `default` when it has none (spans recorded before the attribute existed). A value that
/// is not a valid tenant id is in no tenant.
fn trace_in_tenant(trace: &TraceDetail, tenant: &TenantId) -> bool {
    trace
        .spans
        .iter()
        .all(|span| match span.attributes.get(attr::KRUSTA_TENANT_ID) {
            None => tenant.is_local(),
            // Ids are not normalised, so comparing the text is comparing the ids; a value
            // that is not a valid id matches no tenant.
            Some(value) => value.as_str() == Some(tenant.as_str()),
        })
}

/// Whether `caller` may see `trace`. First, before any other rule, every span is in the
/// caller's tenant (RFC 0011). Then the caller owns every run the trace names (a run that
/// cannot be read back counts as not owned). A trace that names no run is visible only to
/// callers without a principal (authentication off).
async fn may_see_trace(
    runs: &RunManager,
    trace: &TraceDetail,
    caller: &RequestContext,
) -> Result<bool> {
    if !trace_in_tenant(trace, &caller.caller.scope.tenant_id) {
        return Ok(false);
    }
    let named = trace_runs(trace);
    if named.is_empty() {
        return Ok(caller.caller.principal.is_none());
    }
    for run_id in named {
        let Some(run_id) = run_id else {
            return Ok(false);
        };
        if runs.owned(&run_id, caller).await?.is_none() {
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
