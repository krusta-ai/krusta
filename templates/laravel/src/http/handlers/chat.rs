//! The chat page: the user's latest conversation with the assistant.

use krusta::connector::{Store, Thread};
use krusta::id::{ResourceId, ThreadId};
use krusta::message::Message;
use krusta::page::{MAX_PAGE_SIZE, PageRequest};
use krusta::runner::RequestContext;
use krusta_laravel::{Krusta, caller, to_laravel_error};
use laravel::auth::Auth;
use laravel::container::Inject;
use laravel::inertia::{self, Page, props};

use crate::agents::ASSISTANT;
use crate::models::User;

/// Shows the user's latest thread with its messages, or a new, empty thread.
///
/// The thread's resource is the user's Krusta id (`user:<id>`), so each user's memory is their
/// own. A new thread exists only once the first message is sent.
pub async fn show(auth: Auth<User>, krusta: Inject<Krusta>) -> laravel::Result<Page> {
    let context = caller(&auth)
        .await
        .map_err(to_laravel_error)?
        .ok_or_else(|| laravel::abort(401))?;
    let resource = resource_of(&context)?;
    let store = krusta.server().state().store();

    let thread = latest_thread(store.as_ref(), &resource, &context).await?;
    let (thread_id, messages) = match thread {
        Some(thread) => {
            let messages = history(store.as_ref(), &thread.id).await?;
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

fn resource_of(context: &RequestContext) -> laravel::Result<ResourceId> {
    let user_id = context.user_id.as_deref().unwrap_or_default();
    ResourceId::try_from(user_id).map_err(to_laravel_error)
}

/// The newest thread of `resource` that `context` owns. Resource ids are not secret, so
/// another user could create a thread under this one: only the owner's threads count.
async fn latest_thread(
    store: &dyn Store,
    resource: &ResourceId,
    context: &RequestContext,
) -> laravel::Result<Option<Thread>> {
    let page = store
        .list_threads(resource, &PageRequest::first(20))
        .await
        .map_err(to_laravel_error)?;
    Ok(page.items.into_iter().find(|thread| {
        thread
            .owner
            .as_ref()
            .is_some_and(|owner| owner.user_id == context.user_id && owner.tenant_id == context.tenant_id)
    }))
}

/// The thread's messages, oldest first (up to the store's largest page).
async fn history(store: &dyn Store, thread: &ThreadId) -> laravel::Result<Vec<Message>> {
    let page = store
        .list_messages(thread, &PageRequest::first(MAX_PAGE_SIZE))
        .await
        .map_err(to_laravel_error)?;
    Ok(page.items)
}
