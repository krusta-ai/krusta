use app::models::User;
use laravel::testing::prelude::*;

fn message(text: &str, thread_id: &str, resource_id: &str) -> serde_json::Value {
    json!({
        "messages": [{ "role": "user", "content": [{ "type": "text", "text": text }] }],
        "thread_id": thread_id,
        "resource_id": resource_id,
    })
}

#[laravel::test]
async fn guests_are_sent_to_the_login_page(app: Application) {
    app.get("/chat").await.assert_redirect_to("/login");
}

#[laravel::test]
async fn a_new_user_gets_an_empty_thread_of_their_own(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;
    let resource = format!("user:{}", user.id);

    app.get("/chat")
        .acting_as(&user)
        .await
        .assert_inertia()
        .component("Chat")
        .equals("agentId", "assistant")
        .equals("resourceId", resource.as_str())
        .has("threadId")
        .has_count("messages", 0);

    Ok(())
}

#[laravel::test]
async fn the_agent_answers_and_the_chat_shows_the_history(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;
    let resource = format!("user:{}", user.id);
    let thread = "thread-ana";

    let response = app
        .post("/krusta/v1/agents/assistant/runs")
        .header("sec-fetch-site", "same-origin")
        .json(message("hello there", thread, &resource))
        .acting_as(&user)
        .await;
    response.assert_ok();
    assert_eq!(response.json()["run"]["status"], "completed");

    app.get("/chat")
        .acting_as(&user)
        .await
        .assert_inertia()
        .equals("threadId", thread)
        .has_count("messages", 2)
        .equals("messages.1.role", "assistant")
        .equals("messages.1.content.0.text", "hello there");

    Ok(())
}

#[laravel::test]
async fn users_never_see_each_others_threads(app: Application) -> laravel::Result<()> {
    let ana = User::factory().create().await?;
    let bia = User::factory().create().await?;
    // Bia writes into Ana's resource: the thread is still Bia's.
    let ana_resource = format!("user:{}", ana.id);

    app.post("/krusta/v1/agents/assistant/runs")
        .header("sec-fetch-site", "same-origin")
        .json(message("hi", "thread-bia", &ana_resource))
        .acting_as(&bia)
        .await
        .assert_ok();

    app.get("/chat")
        .acting_as(&ana)
        .await
        .assert_inertia()
        .has_count("messages", 0);
    app.get("/krusta/v1/threads/thread-bia/messages")
        .acting_as(&ana)
        .await
        .assert_not_found();

    Ok(())
}
