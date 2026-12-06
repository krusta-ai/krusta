use app::models::User;
use laravel::model::create;
use laravel::testing::prelude::*;

#[laravel::test]
async fn the_login_page_renders(app: Application) {
    app.get("/login").await.assert_inertia().component("auth/Login");
}

#[laravel::test]
async fn users_log_in_and_land_on_the_chat(app: Application) -> laravel::Result<()> {
    let user = create!(User::factory() { email: "ana@example.com" }).await?;

    app.post("/login")
        .form([("email", "ana@example.com"), ("password", "password")])
        .await
        .assert_redirect_to("/chat")
        .assert_authenticated_as(&user);

    Ok(())
}

#[laravel::test]
async fn a_wrong_password_is_rejected(app: Application) -> laravel::Result<()> {
    create!(User::factory() { email: "ana@example.com" }).await?;

    app.post("/login")
        .from("/login")
        .form([("email", "ana@example.com"), ("password", "wrong")])
        .await
        .assert_redirect_back_with_errors(&["email"])
        .assert_guest();

    Ok(())
}

#[laravel::test]
async fn users_sign_up(app: Application) {
    app.post("/register")
        .form([
            ("name", "Ana"),
            ("email", "ana@example.com"),
            ("password", "a-long-password-1"),
            ("password_confirmation", "a-long-password-1"),
        ])
        .await
        .assert_redirect_to("/chat")
        .assert_authenticated();
}

#[laravel::test]
async fn users_log_out(app: Application) -> laravel::Result<()> {
    let user = User::factory().create().await?;

    app.post("/logout").acting_as(&user).await.assert_guest();

    Ok(())
}

#[laravel::test]
async fn sign_ups_are_throttled_per_ip(app: Application) {
    for n in 0..6 {
        let email = format!("user{n}@example.com");
        let response = app
            .post("/register")
            .with_ip([203, 0, 113, 7])
            .form([
                ("name", "Ana"),
                ("email", email.as_str()),
                ("password", "a-long-password-1"),
                ("password_confirmation", "a-long-password-1"),
            ])
            .await;
        if n < 5 {
            response.assert_redirect_to("/chat");
            app.post("/logout").await;
        } else {
            response.assert_status(429);
        }
    }
}
