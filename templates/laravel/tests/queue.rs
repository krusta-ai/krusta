//! Background runs: `Krusta::dispatch` stores a pending run in the app's database and a queue
//! worker runs it.

use app::agents::ASSISTANT;
use app::models::User;
use krusta::api::{CreateRunRequest, InputMessage};
use krusta::id::{AgentId, ResourceId, TenantId};
use krusta::run::RunStatus;
use krusta::runner::RequestContext;
use krusta_laravel::{Krusta, KrustaUser};
use laravel::Application;
use laravel::testing::prelude::*;

/// The test app with a real `database` queue, so the run waits for a worker.
fn database_queue() -> Application {
    app::testing::configure()
        .with_env("QUEUE_CONNECTION", "database")
        .create()
}

fn request(user: &User, text: &str) -> CreateRunRequest {
    CreateRunRequest {
        messages: vec![InputMessage::user(text)],
        thread_id: None,
        resource_id: Some(
            ResourceId::try_from(user.krusta_resource.to_string()).expect("a UUID is a valid resource id"),
        ),
    }
}

/// The caller `krusta_laravel::caller` gives `user` in a request (tests run outside one).
fn caller(user: &User) -> RequestContext {
    let id = format!("{}:{}", <User as KrustaUser>::KIND, user.id);
    RequestContext::for_user(id.try_into().expect("a valid user id"))
}

async fn status(krusta: &Krusta, run: &krusta::id::RunId) -> Option<RunStatus> {
    let run = krusta
        .server()
        .state()
        .store()
        .get_run(&TenantId::local(), run)
        .await
        .expect("the store reads");
    run.map(|run| run.status())
}

#[laravel::test(app = database_queue)]
async fn a_queue_worker_runs_a_dispatched_run(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;
    let krusta = laravel::resolve::<Krusta>().await?;
    let agent = AgentId::try_from(ASSISTANT)?;

    let run = krusta
        .dispatch(&agent, request(&user, "later, please"), caller(&user))
        .await?;
    assert_eq!(status(&krusta, &run).await, Some(RunStatus::Pending));

    app.command("queue:work --stop-when-empty").await.assert_successful();

    assert_eq!(status(&krusta, &run).await, Some(RunStatus::Completed));
    let response = app.get(format!("/krusta/v1/runs/{run}")).acting_as(&user).await;
    response.assert_ok();
    assert_eq!(response.json()["status"], "completed");

    Ok(())
}
