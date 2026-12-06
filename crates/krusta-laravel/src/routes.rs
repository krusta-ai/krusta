//! The routes that mount the Krusta HTTP API v1 inside the app, and the handler behind them.

use axum::http::Uri;
use axum::http::uri::PathAndQuery;
use axum::response::{IntoResponse, Response};
use krusta_core::runner::RequestContext;
use krusta_core::{Error, ErrorCode, Result};
use laravel::auth::Auth;
use laravel::container::Inject;
use laravel::http::middleware::Timeout;
use laravel::routing::Router;
use tower::ServiceExt;

use crate::auth::LaravelCaller;
use crate::{Krusta, KrustaUser, RUN_TIMEOUT, caller, to_laravel_error};

/// Starts a run; without SSE it answers when the run's segment ends.
const CREATE_RUN: &str = "/v1/agents/{agent_id}/runs";
/// Resumes a run; without SSE it answers when the run's segment ends.
const RESUME_RUN: &str = "/v1/runs/{run_id}/resume";
/// Every other route of the API.
const ANY_PATH: &str = "/v1/{*path}";
/// The API root, which `{*path}` does not match.
const ROOT: &str = "/v1";

/// Every pattern [`routes`] registers, to find the app's prefix in the matched pattern.
const PATTERNS: [&str; 4] = [CREATE_RUN, RESUME_RUN, ANY_PATH, ROOT];

/// Registers the Krusta HTTP API v1 on `route` for users of type `U` (the app's
/// [`KrustaUser`]).
///
/// `POST /v1/agents/{agent_id}/runs` and `POST /v1/runs/{run_id}/resume` get
/// `Timeout::after(RUN_TIMEOUT)`, because without SSE they answer when the run's segment
/// ends; `/v1` and `/v1/{*path}` take every method with Laravel's default timeout. Other
/// methods on the two run routes get Laravel's `405`.
///
/// Mount it behind authentication: without it every request is rejected by
/// [`LaravelAuth`](crate::LaravelAuth) with `401`. In the `api` group use
/// `Authenticate::via::<G>()` with a `RequestGuard` for `U`. The prefix must be static (no
/// route parameters).
///
/// ```ignore
/// // src/routes/web.rs
/// route.prefix("/krusta").middleware(Authenticate).group(krusta_laravel::routes::<User>);
/// ```
pub fn routes<U: KrustaUser>(route: &mut Router) {
    route
        .post(CREATE_RUN, forward::<U>)
        .middleware(Timeout::after(RUN_TIMEOUT));
    route
        .post(RESUME_RUN, forward::<U>)
        .middleware(Timeout::after(RUN_TIMEOUT));
    route.any(ROOT, forward::<U>);
    route.any(ANY_PATH, forward::<U>);
}

/// Forwards one request to Krusta's router, as the Laravel user `U`. Registered by
/// [`routes`].
///
/// 1. Reads the caller with [`caller`]. A failure (the user could not be loaded, or the
///    user type's `KIND` or id does not make a valid user id) is answered as Laravel's own
///    `500`, with the Krusta error as its source; a guest adds nothing, so `LaravelAuth`
///    answers `401`.
/// 2. Strips the app's prefix from the raw request path, keeping the query. The decoded
///    `{*path}` parameter is not used: it turns `%2F` back into `/`.
/// 3. Calls Krusta's router with the method, headers and body, and a [`LaravelCaller`]
///    extension in place of Laravel's own extensions. Responses, SSE streams and Krusta's
///    error envelope pass through unchanged.
pub async fn forward<U: KrustaUser>(
    krusta: Inject<Krusta>,
    auth: Auth<U>,
    request: laravel::http::Request,
) -> Response {
    // Resolving the user is the app's side, not the HTTP caller's input: whatever the Krusta
    // error code, it is a server failure (RFC 0007, "Routes").
    let context = match caller(&auth).await {
        Ok(context) => context,
        Err(error) => return laravel::Error::new(500, error).into_response(),
    };
    match forward_request(&krusta, context, request).await {
        Ok(response) => response,
        Err(error) => to_laravel_error(error).into_response(),
    }
}

async fn forward_request(
    krusta: &Krusta,
    context: Option<RequestContext>,
    request: laravel::http::Request,
) -> Result<Response> {
    let pattern = request
        .current_route()
        .map(|route| route.uri().to_owned())
        .ok_or_else(|| internal("`forward` runs outside a route registered by `routes`"))?;
    let uri = strip_prefix(request.uri(), &pattern)?;

    let (parts, body) = request.into_http().into_parts();
    let mut request = axum::http::Request::new(body);
    *request.method_mut() = parts.method;
    *request.uri_mut() = uri;
    *request.version_mut() = parts.version;
    *request.headers_mut() = parts.headers;
    // Laravel's extensions stay behind: its router's path parameters (`{*path}`) would be
    // added to Krusta's own, and Krusta needs nothing else from them.
    if let Some(context) = context {
        request.extensions_mut().insert(LaravelCaller::new(context));
    }
    let Ok(response) = krusta.server().router().oneshot(request).await;
    Ok(response)
}

/// `uri` without the app's prefix: `pattern` (the matched route, such as
/// `/krusta/v1/{*path}`) without the suffix [`routes`] registered, cut from the raw path.
/// The query is kept.
///
/// The prefix is cut by its number of segments, not compared as text: Laravel already
/// matched it, and the raw path holds it percent-encoded (`/caf%C3%A9` for `/café`).
fn strip_prefix(uri: &Uri, pattern: &str) -> Result<Uri> {
    let prefix = PATTERNS
        .iter()
        .find_map(|suffix| pattern.strip_suffix(suffix))
        .ok_or_else(|| internal(format!("`{pattern}` is not a route registered by `routes`")))?;
    if prefix.contains('{') {
        return Err(internal(format!(
            "the prefix of `{pattern}` has route parameters; mount Krusta under a static prefix"
        )));
    }
    let path = skip_segments(uri.path(), prefix.matches('/').count())
        .filter(|rest| *rest == ROOT || rest.starts_with("/v1/"))
        .ok_or_else(|| internal(format!("`{}` does not match `{pattern}`", uri.path())))?;
    let path_and_query = match uri.query() {
        Some(query) => format!("{path}?{query}"),
        None => path.to_owned(),
    };
    let path_and_query = PathAndQuery::try_from(path_and_query)
        .map_err(|err| Error::new(ErrorCode::Internal, "invalid forwarded URI").with_source(err))?;
    Ok(Uri::from(path_and_query))
}

/// `path` without its first `count` segments (`/a/b/c` without 2 is `/c`); `None` when it
/// has fewer.
fn skip_segments(path: &str, count: usize) -> Option<&str> {
    (0..count).try_fold(path, |rest, _| {
        let rest = rest.strip_prefix('/')?;
        Some(&rest[rest.find('/').unwrap_or(rest.len())..])
    })
}

fn internal(message: impl Into<String>) -> Error {
    Error::new(ErrorCode::Internal, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stripped(uri: &str, pattern: &str) -> Option<String> {
        let uri = Uri::try_from(uri).expect("valid URI");
        strip_prefix(&uri, pattern).ok().map(|uri| uri.to_string())
    }

    #[test]
    fn the_prefix_is_stripped_and_the_query_kept() {
        assert_eq!(
            stripped("/krusta/v1/runs?limit=5", "/krusta/v1/{*path}").as_deref(),
            Some("/v1/runs?limit=5")
        );
    }

    #[test]
    fn encoded_slashes_survive() {
        assert_eq!(
            stripped("/krusta/v1/threads/a%2Fb", "/krusta/v1/{*path}").as_deref(),
            Some("/v1/threads/a%2Fb")
        );
    }

    #[test]
    fn every_registered_pattern_gives_the_prefix() {
        assert_eq!(stripped("/k/v1", "/k/v1").as_deref(), Some("/v1"));
        assert_eq!(
            stripped("/k/v1/agents/echo/runs", "/k/v1/agents/{agent_id}/runs").as_deref(),
            Some("/v1/agents/echo/runs")
        );
        assert_eq!(
            stripped("/k/v1/runs/r1/resume", "/k/v1/runs/{run_id}/resume").as_deref(),
            Some("/v1/runs/r1/resume")
        );
    }

    #[test]
    fn encoded_prefixes_are_cut_by_segments() {
        assert_eq!(
            stripped("/caf%C3%A9/api/v1/runs", "/café/api/v1/{*path}").as_deref(),
            Some("/v1/runs")
        );
    }

    #[test]
    fn a_mount_without_prefix_keeps_the_path() {
        assert_eq!(
            stripped("/v1/agents", "/v1/{*path}").as_deref(),
            Some("/v1/agents")
        );
    }

    #[test]
    fn prefixes_with_parameters_are_rejected() {
        assert_eq!(stripped("/t/acme/v1/runs", "/t/{team}/v1/{*path}"), None);
    }

    #[test]
    fn paths_that_do_not_continue_with_v1_are_rejected() {
        assert_eq!(stripped("/krusta/v1x", "/krusta/v1"), None);
        assert_eq!(stripped("/krusta", "/krusta/v1/{*path}"), None);
    }

    #[test]
    fn foreign_patterns_are_rejected() {
        assert_eq!(stripped("/krusta/other", "/krusta/other"), None);
    }
}
