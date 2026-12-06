//! # Krusta Studio
//!
//! The web UI for Krusta (agents, runs and traces), embedded in the Rust binary and served
//! as an [`axum::Router`] under `/studio`.
//!
//! The single-page app lives in `ui/` at the repository root. Vite builds it into
//! `crates/krusta-studio/assets/`, which this crate embeds with `rust-embed`. Build it
//! with `cargo xtask studio` (or `pnpm --dir ui build`). Without a build the crate still
//! compiles and `/studio/` explains how to build the UI.
//!
//! Routes:
//!
//! - `GET /studio` redirects (`308 Permanent Redirect`) to `/studio/`.
//! - `GET /studio/<path>` returns the embedded file at `<path>` with its MIME type. Files
//!   under `/studio/assets/` have content-hashed names, so they are cached forever
//!   (`Cache-Control: public, max-age=31536000, immutable`).
//! - Any other path under `/studio/` returns `index.html` with `Cache-Control: no-cache`,
//!   so deep links such as `/studio/traces/abc` work in the client-side router. Missing
//!   files under `/studio/assets/` are a `404` instead, so broken asset links fail loudly.
//! - When the UI was not built, `/studio/` returns `503 Service Unavailable` with a short
//!   page that says how to build it.
//!
//! Every response carries `X-Content-Type-Options: nosniff`, a strict
//! `Content-Security-Policy` (same origin only) and `Referrer-Policy: no-referrer`. `HEAD` works on every route.
//! The router registers no fallback, so it can be merged next to other routes.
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

use axum::Router;
use axum::body::Body;
use axum::extract::Path;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use rust_embed::RustEmbed;

/// The built UI. `allow_missing` keeps the crate compiling when `assets/` was not built.
#[derive(RustEmbed)]
#[folder = "assets/"]
#[allow_missing = true]
struct Assets;

/// Path prefix the Studio is served under.
const PREFIX: &str = "/studio";
/// Cache policy for content-hashed files under `assets/`.
const CACHE_IMMUTABLE: &str = "public, max-age=31536000, immutable";
/// Cache policy for everything else: always revalidate, so a new deploy shows up at once.
const CACHE_REVALIDATE: &str = "no-cache";
/// The app only talks to its own origin. Inline styles are allowed for the not-built page
/// and React `style` props; scripts must come from the embedded files.
const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; script-src 'self'; \
    style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; \
    object-src 'none'; base-uri 'self'; form-action 'self'; frame-ancestors 'none'";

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

/// The Studio router: serves the embedded UI under `/studio`.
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
    router_for::<Assets, S>()
}

/// The router over any embedded folder `E`, so tests can use fixture folders.
fn router_for<E, S>() -> Router<S>
where
    E: RustEmbed + 'static,
    S: Clone + Send + Sync + 'static,
{
    let index = format!("{PREFIX}/");
    let redirect = Redirect::permanent(&index);
    Router::new()
        .route(PREFIX, get(move || async move { redirect }))
        .route(&index, get(serve_index::<E>))
        .route(&format!("{PREFIX}/{{*path}}"), get(serve_path::<E>))
}

/// `GET /studio/`: the app shell.
async fn serve_index<E: RustEmbed + 'static>() -> Response {
    index::<E>().await
}

/// `GET /studio/<path>`: an embedded file, or the app shell for client-side routes.
async fn serve_path<E: RustEmbed + 'static>(Path(path): Path<String>) -> Response {
    if !is_safe(&path) {
        return respond(
            StatusCode::BAD_REQUEST,
            "text/plain; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from("invalid path"),
        );
    }
    let is_asset = path.starts_with("assets/");
    if let Some(file) = load::<E>(path).await {
        let cache = if is_asset {
            CACHE_IMMUTABLE
        } else {
            CACHE_REVALIDATE
        };
        return respond(
            StatusCode::OK,
            file.metadata.mimetype(),
            cache,
            Body::from(file.data),
        );
    }
    if is_asset {
        return respond(
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from("not found"),
        );
    }
    index::<E>().await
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

/// `index.html`, or the "not built" page when the UI was not built.
async fn index<E: RustEmbed + 'static>() -> Response {
    match load::<E>("index.html".to_owned()).await {
        Some(file) => respond(
            StatusCode::OK,
            "text/html; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from(file.data),
        ),
        None => respond(
            StatusCode::SERVICE_UNAVAILABLE,
            "text/html; charset=utf-8",
            CACHE_REVALIDATE,
            Body::from(NOT_BUILT_PAGE),
        ),
    }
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
fn respond(status: StatusCode, content_type: &str, cache: &'static str, body: Body) -> Response {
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
            (
                header::CONTENT_SECURITY_POLICY,
                HeaderValue::from_static(CONTENT_SECURITY_POLICY),
            ),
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
        router_for::<E, ()>().oneshot(request).await.unwrap()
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

    #[tokio::test]
    async fn does_not_handle_paths_outside_prefix() {
        for uri in ["/other", "/", "/studiox", "/v1/health"] {
            let response = get::<Fixture>(uri).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
        }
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
