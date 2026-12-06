//! Signing up.

use laravel::auth::Auth;
use laravel::hash::Password;
use laravel::inertia::{self, Page, props};
use laravel::model::create;
use laravel::prelude::*;
use laravel::rate_limit::{self, Limit};
use laravel::str;
use laravel::validation::ValidRequest;

use crate::http::handlers::chat;
use crate::models::User;

#[laravel::input]
#[validate(anyone)]
pub struct SignUp {
    #[validate(required, max_length(255))]
    name: String,
    #[transform(lowercase)]
    #[validate(required, email, unique(User::email))]
    email: String,
    #[validate(required, password, confirmed)]
    password: Password,
}

pub async fn create() -> Page {
    inertia::render("auth/Register", props! {})
}

/// Creates the account and logs the user in. At most 5 sign-ups a minute per IP address; behind
/// a proxy, configure trusted proxies so `ip()` is the client's address, not the proxy's.
pub async fn store(auth: Auth<User>, form: ValidRequest<SignUp>) -> laravel::Result<Redirect> {
    let limit = Limit::per_minute(5);
    let key = format!("register:{}", form.request().ip());

    rate_limit::check(&key, limit).await??;
    rate_limit::hit(&key, limit).await?;

    let user = create!(User {
        name: &form.name,
        email: &form.email,
        password: &form.password,
        krusta_resource: str::uuid(),
    })
    .await?;

    auth.login(&user).await?;

    Ok(redirect!(chat::show))
}
