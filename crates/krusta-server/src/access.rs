//! Who may see what: runs, threads and traces belong to the caller that created them
//! (RFC 0006, "Ownership"). Anything owned by another caller answers like an unknown
//! id, so its existence is not revealed.

use std::time::Duration;

use krusta_core::api::{TraceDetail, TraceSummary};
use krusta_core::connector::{Store, Thread, TraceStore};
use krusta_core::id::{ResourceId, RunId, ThreadId};
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::ProjectRole;
use krusta_core::runner::RequestContext;
use krusta_core::trace::attr;
use krusta_core::{Error, Result};

use axum::extract::Request;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

use crate::auth::CallerContext;
use crate::error::ApiError;
use crate::runs::RunManager;
use crate::scoped::Scoped;
use crate::traces::timed;

/// Checks that `caller` may use the tenant-wide tools (datasets, experiments, the tenant's
/// scores, and later annotation queues; RFC 0017, "Who may do what"): with authentication on it
/// needs [`ProjectRole::Owner`] at the tenant level (`scope.project_id` is `None`, so the
/// role covers every project of the tenant), as RFC 0013's span queries do. Any other
/// caller is `policy_denied`. Without a principal (authentication off) every caller may.
pub(crate) fn require_tenant_owner(caller: &RequestContext) -> Result<()> {
    let caller = &caller.caller;
    if caller.principal.is_none()
        || (caller.scope.project_id.is_none() && caller.roles.contains(&ProjectRole::Owner))
    {
        return Ok(());
    }
    Err(Error::policy_denied(
        "this route needs the `owner` role at the tenant level",
    ))
}

/// Middleware: refuses callers who may not use the tenant-wide tools
/// ([`require_tenant_owner`]) before any extractor reads the request. The authentication
/// layer, outside it, has already stored the [`CallerContext`].
pub(crate) async fn tenant_owner_only(
    CallerContext(context): CallerContext,
    request: Request,
    next: Next,
) -> Response {
    match require_tenant_owner(&context) {
        Ok(()) => next.run(request).await,
        Err(err) => ApiError(err).into_response(),
    }
}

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
/// resource id is scoped by its owner (RFC 0006, "Resources"): other callers' threads of
/// the same id are left out, so a page can hold fewer than `page.limit` items while
/// `next_cursor` is set.
pub(crate) async fn list_owned_threads(
    store: &Scoped<'_, dyn Store>,
    resource: &ResourceId,
    page: &PageRequest,
    caller: &RequestContext,
) -> Result<Page<Thread>> {
    let mut threads = store.list_threads(resource, page).await?;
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

/// Whether `caller` owns every run of a trace in its tenant (the store was read with the
/// caller's tenant, RFC 0011). A run that cannot be read back, or a `None` (an attribute
/// that is not a run id), counts as not owned. A trace that names no run is visible only
/// to callers without a principal (authentication off).
async fn owns_runs(
    runs: &RunManager,
    named: impl IntoIterator<Item = Option<RunId>>,
    caller: &RequestContext,
) -> Result<bool> {
    let mut any = false;
    for run_id in named {
        any = true;
        let Some(run_id) = run_id else {
            return Ok(false);
        };
        if runs.owned(&run_id, caller).await?.is_none() {
            return Ok(false);
        }
    }
    Ok(any || caller.caller.principal.is_none())
}

/// Whether `caller` may see a trace it read in full. A `truncated` trace is refused:
/// runs named beyond the spans read would never be checked.
async fn may_see_trace(
    runs: &RunManager,
    trace: &TraceDetail,
    caller: &RequestContext,
) -> Result<bool> {
    if trace.truncated {
        return Ok(false);
    }
    owns_runs(runs, trace_runs(trace), caller).await
}

/// Keeps the traces of `page` that `caller` may see. A summary with the complete list of
/// its runs (`run_ids_complete`) is checked from that list; any other trace is read from
/// `store` in the caller's tenant (each read under `timeout`) and checked span by span.
/// The page can then hold fewer than `limit` items; `next_cursor` still continues the
/// listing.
pub(crate) async fn filter_traces(
    runs: &RunManager,
    store: &dyn TraceStore,
    timeout: Duration,
    mut page: Page<TraceSummary>,
    caller: &RequestContext,
) -> Result<Page<TraceSummary>> {
    let tenant = &caller.caller.scope.tenant_id;
    let mut visible = Vec::with_capacity(page.items.len());
    for summary in page.items {
        let allowed = if summary.run_ids_complete {
            owns_runs(runs, summary.run_ids.iter().cloned().map(Some), caller).await?
        } else {
            match timed(timeout, store.get_trace(tenant, &summary.trace_id)).await? {
                Some(trace) => may_see_trace(runs, &trace, caller).await?,
                None => false,
            }
        };
        if allowed {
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
