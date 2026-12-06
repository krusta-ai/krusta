use app::models::User;
use laravel::testing::TestResponse;
use laravel::testing::prelude::*;

fn message(text: &str, thread_id: &str, resource_id: &str) -> serde_json::Value {
    json!({
        "messages": [{ "role": "user", "content": [{ "type": "text", "text": text }] }],
        "thread_id": thread_id,
        "resource_id": resource_id,
    })
}

/// Starts a run of the assistant as `user`, through the API the chat page uses.
async fn run(app: &Application, user: &User, body: serde_json::Value) -> TestResponse {
    app.post("/krusta/v1/agents/assistant/runs")
        .header("sec-fetch-site", "same-origin")
        .json(body)
        .acting_as(user)
        .await
}

#[laravel::test]
async fn guests_are_sent_to_the_login_page(app: Application) {
    app.get("/chat").await.assert_redirect_to("/login");
}

#[laravel::test]
async fn a_new_user_gets_an_empty_thread_of_their_own(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;

    app.get("/chat")
        .acting_as(&user)
        .await
        .assert_inertia()
        .component("Chat")
        .equals("agentId", "assistant")
        .equals("resourceId", user.krusta_resource.to_string())
        .has("threadId")
        .has_count("messages", 0);

    Ok(())
}

#[laravel::test]
async fn the_agent_answers_and_the_chat_shows_the_history(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;
    let resource = user.krusta_resource.to_string();

    let response = run(&app, &user, message("hello there", "thread-ana", &resource)).await;
    response.assert_ok();
    assert_eq!(response.json()["run"]["status"], "completed");

    app.get("/chat")
        .acting_as(&user)
        .await
        .assert_inertia()
        .equals("threadId", "thread-ana")
        .has_count("messages", 2)
        .equals("messages.1.role", "assistant")
        .equals("messages.1.content.0.text", "hello there");

    Ok(())
}

#[laravel::test]
async fn users_never_see_or_block_each_others_chats(app: Application) -> laravel::Result<()> {
    let ana = User::factory().create().await?;
    let bia = User::factory().create().await?;
    let ana_resource = ana.krusta_resource.to_string();

    // Bia claims a resource named after Ana's id: it is not the one Ana's chat uses.
    run(&app, &bia, message("hi", "thread-bia", &format!("user:{}", ana.id)))
        .await
        .assert_ok();
    // Even knowing Ana's resource, Bia cannot write into it once Ana has chatted.
    run(&app, &ana, message("mine", "thread-ana", &ana_resource))
        .await
        .assert_ok();
    run(&app, &bia, message("hi", "thread-bia-2", &ana_resource))
        .await
        .assert_not_found();

    app.get("/chat")
        .acting_as(&ana)
        .await
        .assert_inertia()
        .equals("threadId", "thread-ana")
        .has_count("messages", 2);
    app.get("/krusta/v1/threads/thread-bia/messages")
        .acting_as(&ana)
        .await
        .assert_not_found();

    Ok(())
}

/// Answers the run's pending tool approval as `user`.
async fn resume(app: &Application, user: &User, run_id: &str, payload: serde_json::Value) -> TestResponse {
    app.post(format!("/krusta/v1/runs/{run_id}/resume"))
        .header("sec-fetch-site", "same-origin")
        .json(json!({ "payload": payload }))
        .acting_as(user)
        .await
}

/// Answers the run's pending tool approval and waits until the run ends.
async fn answer_approval(app: &Application, user: &User, run_id: &str, payload: serde_json::Value) {
    resume(app, user, run_id, payload).await.assert_status(202);
    // The events stream ends with the run, so reading it all waits for the tool's result.
    app.get(format!("/krusta/v1/runs/{run_id}/events"))
        .acting_as(user)
        .await
        .assert_ok();
}

#[laravel::test]
async fn feedback_is_sent_only_after_the_user_approves_it(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;
    let resource = user.krusta_resource.to_string();
    let command = r#"/send_feedback {"message": "Nice app"}"#;

    let response = run(&app, &user, message(command, "thread-ana", &resource)).await;
    response.assert_ok();
    let run = &response.json()["run"];
    assert_eq!(run["status"], "suspended");
    assert_eq!(response.json()["messages"][0]["content"][0]["name"], "send_feedback");

    let run_id = run["id"].as_str().expect("run id");
    answer_approval(&app, &user, run_id, json!({ "approved": true })).await;

    app.get("/chat")
        .acting_as(&user)
        .await
        .assert_inertia()
        .equals("messages.3.content.0.text", r#"The tool answered: {"sent":true}"#);

    Ok(())
}

#[laravel::test]
async fn declined_feedback_reaches_the_model_as_an_error(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;
    let resource = user.krusta_resource.to_string();
    let command = r#"/send_feedback {"message": "Nice app"}"#;

    let response = run(&app, &user, message(command, "thread-ana", &resource)).await;
    let run_id = response.json()["run"]["id"].as_str().expect("run id").to_owned();
    let decline = json!({ "approved": false, "reason": "not now" });
    answer_approval(&app, &user, &run_id, decline).await;

    app.get("/chat").acting_as(&user).await.assert_inertia().equals(
        "messages.3.content.0.text",
        "The tool failed: a person declined this call of `send_feedback`: not now",
    );

    Ok(())
}

#[laravel::test]
async fn only_the_owner_answers_an_approval(app: Application) -> laravel::Result<()> {
    let ana = User::factory().create().await?;
    let bia = User::factory().create().await?;
    let resource = ana.krusta_resource.to_string();
    let command = r#"/send_feedback {"message": "Nice app"}"#;

    let response = run(&app, &ana, message(command, "thread-ana", &resource)).await;
    let run_id = response.json()["run"]["id"].as_str().expect("run id").to_owned();

    resume(&app, &bia, &run_id, json!({ "approved": true }))
        .await
        .assert_not_found();
    app.get(format!("/krusta/v1/runs/{run_id}"))
        .acting_as(&ana)
        .await
        .assert_ok()
        .assert_json_path("status", "suspended");

    Ok(())
}
