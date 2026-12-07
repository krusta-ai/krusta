//! # Krusta Studio
//!
//! The web UI for Krusta (agents, runs and traces), embedded in the Rust binary and served
//! as an [`axum::Router`], by default under `/studio`.
//!
//! The single-page app lives in `ui/` at the repository root. Vite builds it into
//! `crates/krusta-studio/assets/`, which this crate embeds with `rust-embed`. Build it
//! with `cargo xtask studio` (or `pnpm --dir ui build`). Without a build the crate still
//! compiles and the Studio explains how to build the UI.
//!
//! [`router`] serves the Studio under `/studio`, calling the API of its own origin. A
//! [`Studio`] built with [`Studio::builder`] changes that: another base path (behind a
//! proxy, or `/`), one or more remote Krusta servers, and the built files from a CDN.
//!
//! Routes, with `<base>` the base path (`/studio` by default):
//!
//! - `GET <base>` redirects (`308 Permanent Redirect`) to `<base>/`.
//! - `GET <base>/<path>` returns the embedded file at `<path>` with its MIME type. Files
//!   under `<base>/assets/` have content-hashed names, so they are cached forever
//!   (`Cache-Control: public, max-age=31536000, immutable`).
//! - Any other path under `<base>/` returns `index.html` with `Cache-Control: no-cache`,
//!   so deep links such as `/studio/traces/abc` work in the client-side router. Missing
//!   files under `<base>/assets/` are a `404` instead, so broken asset links fail loudly.
//!   `index.html` is rewritten on the way out: its links point at the asset base, and two
//!   `<meta>` tags carry the base path and the API URLs to the UI.
//! - When the UI was not built, `<base>/` returns `503 Service Unavailable` with a short
//!   page that says how to build it. [`ui_built`] tells a program so up front, for example
//!   to print a warning at startup.
//!
//! Every response carries `X-Content-Type-Options: nosniff`, a strict
//! `Content-Security-Policy` (the Studio's own origin, plus the configured servers and asset
//! URL) and `Referrer-Policy: no-referrer`. `HEAD` works on every route.
//! Under any base path but `/` the router registers no fallback, so it can be merged next
//! to other routes.
//!
//! ## Example
//!
//! Mount the Studio next to an API router:
//!
//! ```
//! use axum::Router;
//! use axum::routing::get;
//!
//! let api: Router = Router::new().route("/health", get(|| async { "ok" }));
//! let app: Router = Router::new()
//!     .nest("/v1", api)
//!     .merge(krusta_studio::router());
//! # let _ = app;
//! ```
//!
//! Serve it on its own, at the root, for two remote servers:
//!
//! ```
//! use krusta_studio::Studio;
//!
//! let studio = Studio::builder()
//!     .base_path("/")
//!     .server_url("https://agents.example.com")
//!     .server_url("https://staging.example.com")
//!     .build()?;
//! let app: axum::Router = studio.router();
//! # let _ = app;
//! # Ok::<(), krusta_core::Error>(())
//! ```

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use rust_embed::RustEmbed;

mod config;

pub use config::{DEFAULT_API_PREFIX, DEFAULT_BASE_PATH, Studio, StudioBuilder};

/// The built UI. `allow_missing` keeps the crate compiling when `assets/` was not built.
#[derive(RustEmbed)]
#[folder = "assets/"]
#[allow_missing = true]
struct Assets;

/// Cache policy for content-hashed files under `assets/`.
const CACHE_IMMUTABLE: &str = "public, max-age=31536000, immutable";
/// Cache policy for everything else: always revalidate, so a new deploy shows up at once.
const CACHE_REVALIDATE: &str = "no-cache";
/// What the build writes in front of every file it links from `index.html` (Vite's
/// relative `base`). The server replaces it with the asset base.
const RELATIVE_LINK: &str = "=\"./";

/// Page shown at `/studio/` when the UI was not built into `assets/`.
const NOT_BUILT_PAGE: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Krusta Studio is not built</title>
<style>
body { font-family: system-ui, sans-serif; max-width: 40rem; margin: 4rem auto; padding: 0 1rem; line-height: 1.5; }
code { background: rgba(127, 127, 127, 0.15); padding: 0.1rem 0.3rem; border-radius: 0.25rem; }
</style>
</head>
<body>
<h1>Krusta Studio is not built</h1>
<p>This binary was compiled without the Studio UI.</p>
<p>From the repository root, run <code>cargo xtask studio</code> (or <code>pnpm --dir ui build</code>), then rebuild the binary.</p>
</body>
</html>
"#;

/// Whether the Studio UI was built into this binary.
///
/// `false` means every page of the Studio answers `503` with the "not built" page: the
/// binary was compiled before `cargo xtask studio` ran, for example by
/// `cargo install --git`. Programs that serve the Studio call it at startup to say so in
/// the terminal, instead of letting the user find out in the browser.
///
/// In debug builds `rust-embed` reads `assets/` from disk, so this is blocking I/O: call
/// it before starting the async runtime, or through `tokio::task::spawn_blocking`.
///
/// ```
/// if !krusta_studio::ui_built() {
///     eprintln!("{}", krusta_studio::NOT_BUILT_HINT);
/// }
/// ```
#[must_use]
pub fn ui_built() -> bool {
    ui_built_in::<Assets>()
}

/// One line, for a terminal, that says the Studio UI is missing and how to get it.
pub const NOT_BUILT_HINT: &str = "Krusta Studio is not built into this binary, so its \
pages answer 503. `cargo install --git` and Git dependencies cannot build the UI: run \
`cargo xtask studio` in a checkout of the krusta repository, then restart a debug build or \
build again from that checkout (`cargo install --path crates/krusta-cli`, or \
`krusta new --krusta-path <checkout>`).";

/// [`ui_built`] over any embedded folder `E`, so tests can use fixture folders.
fn ui_built_in<E: RustEmbed>() -> bool {
    E::get("index.html").is_some()
}

/// The Studio router with the default settings ([`Studio::default`]): serves the embedded
/// UI under `/studio` and calls the API of its own origin under `/v1`.
///
/// Generic over the router state, so it can be merged into a stateful router. It registers
/// no fallback: requests outside `/studio` are left to the router it is merged into.
///
/// ```
/// let app: axum::Router = krusta_studio::router();
/// # let _ = app;
/// ```
pub fn router<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Studio::default().router()
}

impl Studio {
    /// The router that serves this Studio under its base path.
    ///
    /// With a base path other than `/` it registers no fallback, like [`router`]. With
    /// `/` every `GET` path that no other merged route claims is the Studio's and answers
    /// `index.html`, for the client-side router, except paths under the API prefix
    /// (`/v1/...`), which answer `404`; other methods answer `404` too.
    pub fn router<S>(&self) -> Router<S>
    where
        S: Clone + Send + Sync + 'static,
    {
        router_for::<Assets, S>(self)
    }
}

/// The router over any embedded folder `E`, so tests can use fixture folders.
fn router_for<E, S>(studio: &Studio) -> Router<S>
where
    E: RustEmbed + 'static,
    S: Clone + Send + Sync + 'static,
{
    let studio = Arc::new(studio.clone());
    let prefix = studio.route_prefix().to_owned();
    let index = format!("{prefix}/");
    let wildcard = format!("{prefix}/{{*path}}");
    let on_index = {
        let studio = Arc::clone(&studio);
        move || async move { index_response::<E>(&studio).await }
    };
    let on_path =
        move |Path(path): Path<String>| async move { serve_path::<E>(&studio, path).await };
    let mut on_index = get(on_index);
    let mut on_path = get(on_path);
    if prefix.is_empty() {
        // At the root the Studio sees every path no other route claims: answer other
        // methods `404`, like a router without the Studio, rather than `405`.
        on_index = on_index.fallback(|| async { StatusCode::NOT_FOUND });
        on_path = on_path.fallback(|| async { StatusCode::NOT_FOUND });
    }
    let mut router = Router::new()
        .route(&index, on_index)
        .route(&wildcard, on_path);
    if !prefix.is_empty() {
        let redirect = Redirect::permanent(&index);
        router = router.route(&prefix, get(move || async move { redirect }));
    }
    router
}

/// `GET <base>/<path>`: an embedded file, or the app shell for client-side routes.
async fn serve_path<E: RustEmbed + 'static>(studio: &Studio, path: String) -> Response {
    if !is_safe(&path) {
        return respond(
            studio,
            StatusCode::BAD_REQUEST,
            "text/plain; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from("invalid path"),
        );
    }
    if is_api_path(studio, &path) {
        return respond(
            studio,
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from("not found"),
        );
    }
    let is_asset = path.starts_with("assets/");
    // `index.html` is rewritten for this Studio; never serve the raw build output.
    if path != "index.html"
        && let Some(file) = load::<E>(path).await
    {
        let cache = if is_asset {
            CACHE_IMMUTABLE
        } else {
            CACHE_REVALIDATE
        };
        return respond(
            studio,
            StatusCode::OK,
            file.metadata.mimetype(),
            cache,
            Body::from(file.data),
        );
    }
    if is_asset {
        return respond(
            studio,
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from("not found"),
        );
    }
    index_response::<E>(studio).await
}

/// Whether a Studio at the root got a path under the API prefix (`v1`, `v1/nope`): the
/// API did not claim it, so it is a missing API route, never a client-side route.
fn is_api_path(studio: &Studio, path: &str) -> bool {
    if !studio.route_prefix().is_empty() {
        return false;
    }
    let prefix = studio.api_prefix().trim_start_matches('/');
    let path = path.strip_suffix('/').unwrap_or(path);
    path == prefix || path.starts_with(&format!("{prefix}/"))
}

/// Reads an embedded file. In debug builds `rust-embed` reads it from disk, which is
/// blocking I/O, so the lookup runs on Tokio's blocking pool, never on a runtime worker.
/// Release builds pay the same small hop on purpose, so both builds share one code path.
/// A blocking task that fails (it cannot in practice) counts as a missing file.
async fn load<E: RustEmbed + 'static>(path: String) -> Option<rust_embed::EmbeddedFile> {
    tokio::task::spawn_blocking(move || E::get(&path))
        .await
        .ok()
        .flatten()
}

/// `index.html` rewritten for `studio`, or the "not built" page when the UI was not built.
async fn index_response<E: RustEmbed + 'static>(studio: &Studio) -> Response {
    match load::<E>("index.html".to_owned()).await {
        Some(file) => respond(
            studio,
            StatusCode::OK,
            "text/html; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from(render_index(&String::from_utf8_lossy(&file.data), studio)),
        ),
        None => respond(
            studio,
            StatusCode::SERVICE_UNAVAILABLE,
            "text/html; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from(NOT_BUILT_PAGE),
        ),
    }
}

/// Points the links of the built `index.html` at the asset base and hands the settings
/// to the UI in `<meta>` tags (the policy forbids inline scripts):
///
/// - `krusta-studio-base-path`: the base path, `/` for the root;
/// - `krusta-studio-api-urls`: the API URLs, space-separated, the default first.
fn render_index(html: &str, studio: &Studio) -> String {
    let links = format!("=\"{}/", escape_attribute(studio.asset_base()));
    let html = html.replace(RELATIVE_LINK, &links);
    let meta = format!(
        "<meta name=\"krusta-studio-base-path\" content=\"{}\">\
         <meta name=\"krusta-studio-api-urls\" content=\"{}\">",
        escape_attribute(studio.base_path()),
        escape_attribute(&studio.api_urls().join(" ")),
    );
    match html.find("</head>") {
        Some(at) => format!("{}{meta}{}", &html[..at], &html[at..]),
        None => format!("{meta}{html}"),
    }
}

/// Escapes a value for a double-quoted HTML attribute. Validated paths and URLs never
/// hold these characters; this is a second line of defence.
fn escape_attribute(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '"' => out.push_str("&quot;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// Whether a request path (already percent-decoded) is a plain relative path: no empty,
/// `.` or `..` segments and no backslashes, so it cannot name anything outside the root.
/// One trailing slash is allowed, so client routes such as `traces/` still work.
fn is_safe(path: &str) -> bool {
    let path = path.strip_suffix('/').unwrap_or(path);
    !path.contains('\\')
        && path
            .split('/')
            .all(|segment| !matches!(segment, "" | "." | ".."))
}

/// A response with the headers every Studio response carries.
fn respond(
    studio: &Studio,
    status: StatusCode,
    content_type: &str,
    cache: &'static str,
    body: Body,
) -> Response {
    let content_type = HeaderValue::from_str(content_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    (
        status,
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, HeaderValue::from_static(cache)),
            (
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            ),
            (header::CONTENT_SECURITY_POLICY, studio.csp().clone()),
            // The CLI opens the Studio with `?token=`: never send it on in a Referer.
            (
                header::REFERRER_POLICY,
                HeaderValue::from_static("no-referrer"),
            ),
        ],
        body,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, to_bytes};
    use axum::http::{Method, Request, StatusCode, header};
    use axum::response::Response;
    use rust_embed::RustEmbed;
    use tower::ServiceExt;

    use super::*;

    #[derive(RustEmbed)]
    #[folder = "tests/fixtures/studio"]
    struct Fixture;

    /// A folder that does not exist: the UI was not built.
    #[derive(RustEmbed)]
    #[folder = "tests/fixtures/not-built"]
    #[allow_missing = true]
    struct NotBuilt;

    async fn send<E: RustEmbed + 'static>(method: Method, uri: &str) -> Response {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        router_for::<E, ()>(&Studio::default())
            .oneshot(request)
            .await
            .unwrap()
    }

    async fn get<E: RustEmbed + 'static>(uri: &str) -> Response {
        send::<E>(Method::GET, uri).await
    }

    fn header_of(response: &Response, name: header::HeaderName) -> &str {
        response.headers()[name].to_str().unwrap()
    }

    async fn body(response: Response) -> String {
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    /// `Fixture` whose lookups block like the disk reads `rust-embed` does in debug builds.
    struct SlowFixture;

    impl RustEmbed for SlowFixture {
        fn get(file_path: &str) -> Option<rust_embed::EmbeddedFile> {
            std::thread::sleep(std::time::Duration::from_millis(300));
            Fixture::get(file_path)
        }

        fn iter() -> impl Iterator<Item = std::borrow::Cow<'static, str>> + 'static {
            Fixture::iter()
        }
    }

    /// On a single-threaded runtime a blocking read would stall every other task; with
    /// the read on the blocking pool a timer task still fires while the request waits.
    #[tokio::test(flavor = "current_thread")]
    async fn embedded_reads_do_not_block_the_runtime() {
        let request = get::<SlowFixture>("/studio/");
        tokio::pin!(request);
        tokio::select! {
            biased;
            () = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            _ = &mut request => panic!("the request finished before the timer: it blocked"),
        }
        assert_eq!(request.await.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn serves_index_at_root() {
        let response = get::<Fixture>("/studio/").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            header_of(&response, header::CONTENT_TYPE),
            "text/html; charset=utf-8"
        );
        assert_eq!(header_of(&response, header::CACHE_CONTROL), "no-cache");
        assert_eq!(
            header_of(&response, header::X_CONTENT_TYPE_OPTIONS),
            "nosniff"
        );
        assert_eq!(header_of(&response, header::REFERRER_POLICY), "no-referrer");
        let csp = header_of(&response, header::CONTENT_SECURITY_POLICY);
        assert!(csp.contains("script-src 'self';"), "{csp}");
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
        assert!(body(response).await.contains("Krusta Studio fixture"));
    }

    #[tokio::test]
    async fn deep_link_with_trailing_slash_falls_back_to_index() {
        let response = get::<Fixture>("/studio/traces/").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(body(response).await.contains("Krusta Studio fixture"));
    }

    #[tokio::test]
    async fn redirects_prefix_without_slash() {
        let response = get::<Fixture>("/studio").await;
        assert_eq!(response.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(header_of(&response, header::LOCATION), "/studio/");
    }

    #[tokio::test]
    async fn deep_link_falls_back_to_index() {
        let response = get::<Fixture>("/studio/traces/abc").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header_of(&response, header::CACHE_CONTROL), "no-cache");
        assert!(body(response).await.contains("Krusta Studio fixture"));
    }

    #[tokio::test]
    async fn serves_hashed_asset_as_immutable() {
        let response = get::<Fixture>("/studio/assets/app-abc123.js").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(header_of(&response, header::CONTENT_TYPE).contains("javascript"));
        assert_eq!(
            header_of(&response, header::CACHE_CONTROL),
            "public, max-age=31536000, immutable"
        );
        assert_eq!(
            header_of(&response, header::X_CONTENT_TYPE_OPTIONS),
            "nosniff"
        );
        assert!(body(response).await.contains("krusta studio fixture"));
    }

    #[tokio::test]
    async fn serves_other_files_with_mime_and_revalidation() {
        let response = get::<Fixture>("/studio/favicon.svg").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header_of(&response, header::CONTENT_TYPE), "image/svg+xml");
        assert_eq!(header_of(&response, header::CACHE_CONTROL), "no-cache");
    }

    #[tokio::test]
    async fn missing_asset_is_not_found() {
        let response = get::<Fixture>("/studio/assets/missing-000.js").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert!(!body(response).await.contains("Krusta Studio fixture"));
    }

    #[tokio::test]
    async fn rejects_path_traversal() {
        for uri in [
            "/studio/../Cargo.toml",
            "/studio/assets/../index.html",
            "/studio/%2e%2e/Cargo.toml",
            "/studio/assets/%2E%2E/%2E%2E/src/lib.rs",
            "/studio/./index.html",
            "/studio/assets//app-abc123.js",
            "/studio/..%5Csrc%5Clib.rs",
        ] {
            let response = get::<Fixture>(uri).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
        }
    }

    #[tokio::test]
    async fn head_has_headers_and_no_body() {
        let response = send::<Fixture>(Method::HEAD, "/studio/assets/app-abc123.js").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(header_of(&response, header::CONTENT_TYPE).contains("javascript"));
        assert_eq!(body(response).await, "");
    }

    #[tokio::test]
    async fn not_built_page_when_index_is_missing() {
        for uri in ["/studio/", "/studio/traces/abc"] {
            let response = get::<NotBuilt>(uri).await;
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE, "{uri}");
            assert_eq!(
                header_of(&response, header::CONTENT_TYPE),
                "text/html; charset=utf-8"
            );
            assert!(body(response).await.contains("cargo xtask studio"));
        }
    }

    #[test]
    fn ui_built_reports_whether_index_is_embedded() {
        assert!(ui_built_in::<Fixture>());
        assert!(!ui_built_in::<NotBuilt>());
    }

    #[test]
    fn not_built_hint_says_how_to_build() {
        assert!(NOT_BUILT_HINT.contains("cargo xtask studio"));
        assert!(!NOT_BUILT_HINT.contains('\n'), "one line for a terminal");
    }

    #[tokio::test]
    async fn does_not_handle_paths_outside_prefix() {
        for uri in ["/other", "/", "/studiox", "/v1/health"] {
            let response = get::<Fixture>(uri).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
        }
    }

    async fn get_with<E: RustEmbed + 'static>(studio: &Studio, uri: &str) -> Response {
        let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
        router_for::<E, ()>(studio).oneshot(request).await.unwrap()
    }

    #[tokio::test]
    async fn index_carries_the_settings_and_relative_links() {
        let response = get::<Fixture>("/studio/").await;
        let html = body(response).await;
        assert!(
            html.contains(r#"src="/studio/assets/app-abc123.js""#),
            "{html}"
        );
        assert!(html.contains(r#"href="/studio/favicon.svg""#), "{html}");
        assert!(!html.contains("\"./"), "{html}");
        assert!(
            html.contains(r#"<meta name="krusta-studio-base-path" content="/studio">"#),
            "{html}"
        );
        assert!(
            html.contains(r#"<meta name="krusta-studio-api-urls" content="/v1">"#),
            "{html}"
        );
        // The meta tags go in the head, before the page's own content.
        assert!(html.find("krusta-studio-base-path") < html.find("</head>"));
    }

    #[tokio::test]
    async fn index_html_by_name_is_rewritten_too() {
        let html = body(get::<Fixture>("/studio/index.html").await).await;
        assert!(
            html.contains(r#"src="/studio/assets/app-abc123.js""#),
            "{html}"
        );
        assert!(html.contains("krusta-studio-base-path"), "{html}");
    }

    #[tokio::test]
    async fn serves_under_another_base_path() {
        let studio = Studio::builder()
            .base_path("/tools/studio")
            .build()
            .unwrap();
        let response = get_with::<Fixture>(&studio, "/tools/studio").await;
        assert_eq!(response.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(header_of(&response, header::LOCATION), "/tools/studio/");

        let response = get_with::<Fixture>(&studio, "/tools/studio/traces/abc").await;
        assert_eq!(response.status(), StatusCode::OK);
        let html = body(response).await;
        assert!(
            html.contains(r#"src="/tools/studio/assets/app-abc123.js""#),
            "{html}"
        );
        assert!(html.contains(r#"content="/tools/studio""#), "{html}");

        let response = get_with::<Fixture>(&studio, "/tools/studio/assets/app-abc123.js").await;
        assert_eq!(response.status(), StatusCode::OK);
        for uri in ["/studio/", "/tools/", "/tools/studiox"] {
            let response = get_with::<Fixture>(&studio, uri).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
        }
    }

    #[tokio::test]
    async fn serves_at_the_root() {
        let studio = Studio::builder().base_path("/").build().unwrap();
        let html = body(get_with::<Fixture>(&studio, "/").await).await;
        assert!(html.contains(r#"src="/assets/app-abc123.js""#), "{html}");
        assert!(html.contains(r#"content="/""#), "{html}");
        let response = get_with::<Fixture>(&studio, "/traces/abc").await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = get_with::<Fixture>(&studio, "/assets/app-abc123.js").await;
        assert!(header_of(&response, header::CONTENT_TYPE).contains("javascript"));
    }

    #[tokio::test]
    async fn root_studio_leaves_api_paths_missing() {
        use axum::routing::{get as route_get, post};
        let studio = Studio::builder().base_path("/").build().unwrap();
        let api: Router = Router::new().route("/health", route_get(|| async { "ok" }));
        let app: Router = Router::new()
            .route("/hook", post(|| async { "hook" }))
            .nest("/v1", api)
            .merge(router_for::<Fixture, ()>(&studio));
        let call = |method: Method, uri: &str| {
            let request = Request::builder()
                .method(method)
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            app.clone().oneshot(request)
        };
        assert_eq!(
            call(Method::GET, "/v1/health").await.unwrap().status(),
            StatusCode::OK
        );
        for uri in ["/v1", "/v1/", "/v1/nope", "/v1/a/b"] {
            let response = call(Method::GET, uri).await.unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
        }
        let response = call(Method::POST, "/v1/nope").await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let response = call(Method::POST, "/").await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let response = call(Method::POST, "/hook").await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        // Paths that only start like the prefix are client routes.
        let response = call(Method::GET, "/v1x").await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn remote_servers_and_cdn() {
        let studio = Studio::builder()
            .server_url("https://agents.example.com")
            .server_url("https://staging.example.com/krusta")
            .asset_url("https://cdn.example.com/studio/1")
            .build()
            .unwrap();
        let response = get_with::<Fixture>(&studio, "/studio/").await;
        let csp = header_of(&response, header::CONTENT_SECURITY_POLICY).to_owned();
        assert!(
            csp.contains(
                "connect-src 'self' https://agents.example.com https://staging.example.com;"
            ),
            "{csp}"
        );
        assert!(
            csp.contains("script-src 'self' https://cdn.example.com;"),
            "{csp}"
        );
        let html = body(response).await;
        assert!(
            html.contains(r#"src="https://cdn.example.com/studio/1/assets/app-abc123.js""#),
            "{html}"
        );
        assert!(
            html.contains(
                r#"content="https://agents.example.com/v1 https://staging.example.com/krusta/v1""#
            ),
            "{html}"
        );
        // Every response carries the same policy, assets included.
        let response = get_with::<Fixture>(&studio, "/studio/assets/app-abc123.js").await;
        assert_eq!(header_of(&response, header::CONTENT_SECURITY_POLICY), csp);
    }

    #[test]
    fn escapes_attributes() {
        assert_eq!(
            escape_attribute(r#"a&b"c<d>e'f"#),
            "a&amp;b&quot;c&lt;d&gt;e&#39;f"
        );
    }

    #[test]
    fn meta_tags_without_a_head_go_first() {
        let html = render_index("<p>x</p>", &Studio::default());
        assert!(
            html.starts_with("<meta name=\"krusta-studio-base-path\""),
            "{html}"
        );
    }

    #[test]
    fn safe_paths() {
        assert!(is_safe("index.html"));
        assert!(is_safe("assets/app-abc123.js"));
        assert!(is_safe("traces/abc"));
        assert!(!is_safe(".."));
        assert!(!is_safe("a/../b"));
        assert!(!is_safe("a\\b"));
        assert!(!is_safe("a//b"));
        assert!(!is_safe(""));
    }
}
