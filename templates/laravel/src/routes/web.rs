use laravel::auth::{Authenticate, RedirectIfAuthenticated};
use laravel::prelude::*;

use crate::http::handlers::{chat, registration, session, welcome};
use crate::models::User;

pub fn routes(route: &mut Router) {
    route.get("/", welcome::show);

    route.middleware(RedirectIfAuthenticated).group(|route| {
        route.get("/login", session::create);
        route.post("/login", session::store);
        route.get("/register", registration::create);
        route.post("/register", registration::store);
    });

    route.middleware(Authenticate).group(|route| {
        route.get("/chat", chat::show);
        route.post("/logout", session::destroy);
    });

    // The Krusta HTTP API v1, for the chat page: the session cookie identifies the user and
    // writes need the CSRF token, which `@krusta/chat`'s `xsrfFetch` sends.
    route
        .prefix("/krusta")
        .middleware(Authenticate)
        .group(krusta_laravel::routes::<User>);

    route.fallback(async || laravel::abort(404));
}
