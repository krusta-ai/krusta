//! The chat page: the user's latest conversation with the assistant.

use krusta::connector::{Store, Thread};
use krusta::id::{ResourceId, TenantId, ThreadId};
use krusta::message::Message;
use krusta::page::{MAX_PAGE_SIZE, PageRequest};
use krusta::runner::RequestContext;
use krusta_laravel::{Krusta, caller, to_laravel_error};
use laravel::auth::{Auth, Authenticated};
use laravel::container::Inject;
use laravel::inertia::{self, Page, props};

use crate::agents::ASSISTANT;
use crate::models::User;

/// The most messages the page shows: the newest ones of a longer thread.
const HISTORY_LIMIT: usize = 1000;

/// Shows the user's latest thread with its messages, or a new, empty thread.
///
/// The thread's resource is the user's `krusta_resource`; a resource id is scoped by its
/// owner, so each user's memory is their own. A new thread exists only once the first message
/// is sent.
pub async fn show(user: Authenticated<User>, auth: Auth<User>, krusta: Inject<Krusta>) -> laravel::Result<Page> {
    let context = caller(&auth)
        .await
        .map_err(to_laravel_error)?
        .ok_or_else(|| laravel::abort(401))?;
    let resource = ResourceId::try_from(user.krusta_resource.to_string()).map_err(to_laravel_error)?;
    let store = krusta.server().state().store();

    let thread = latest_thread(store.as_ref(), &resource, &context).await?;
    let (thread_id, messages) = match thread {
        Some(thread) => {
            let messages = history(store.as_ref(), &thread.tenant_id, &thread.id).await?;
            (thread.id, messages)
        }
        None => (ThreadId::generate(), Vec::new()),
    };

    Ok(inertia::render(
        "Chat",
        props! {
            agentId => ASSISTANT,
            threadId => thread_id,
            resourceId => resource,
            messages,
        },
    ))
}

/// The newest thread of `resource` in the caller's tenant that `context` owns. App code that reads the store
/// directly checks ownership itself (RFC 0007, "Ownership") with `Caller::owns`, the rule
/// the server uses.
async fn latest_thread(
    store: &dyn Store,
    resource: &ResourceId,
    context: &RequestContext,
) -> laravel::Result<Option<Thread>> {
    // A resource id is scoped by its owner, so other users' threads of the same id are
    // skipped: page until the user's newest one.
    let mut request = PageRequest::first(MAX_PAGE_SIZE);
    loop {
        let page = store
            .list_threads(&context.caller.scope.tenant_id, resource, &request)
            .await
            .map_err(to_laravel_error)?;
        let mine = page
            .items
            .into_iter()
            .find(|thread| thread.owner.is_some() && context.caller.owns(&thread.tenant_id, thread.owner.as_ref()));
        match (mine, page.next_cursor) {
            (Some(thread), _) => return Ok(Some(thread)),
            (None, Some(cursor)) => request.cursor = Some(cursor),
            (None, None) => return Ok(None),
        }
    }
}

/// The thread's messages, oldest first: the newest [`HISTORY_LIMIT`] of them. The store lists
/// oldest first only, so a very long thread is read in full (one read per 1000 messages).
async fn history(store: &dyn Store, tenant: &TenantId, thread: &ThreadId) -> laravel::Result<Vec<Message>> {
    let mut messages = Vec::new();
    let mut request = PageRequest::first(MAX_PAGE_SIZE);
    loop {
        let page = store
            .list_messages(tenant, thread, &request)
            .await
            .map_err(to_laravel_error)?;
        messages.extend(page.items);
        if messages.len() > HISTORY_LIMIT {
            messages.drain(..messages.len() - HISTORY_LIMIT);
        }
        match page.next_cursor {
            Some(cursor) => request.cursor = Some(cursor),
            None => return Ok(messages),
        }
    }
}
