//! `http_fetch` against a local HTTP server.

use std::time::Duration;

use krusta_core::ErrorCode;
use krusta_core::id::{RunId, ToolCallId};
use krusta_core::tool::{Tool, ToolContext};
use krusta_tools::{HttpFetch, HttpFetchBuilder, NetworkAccess};
use serde_json::{Value, json};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn ctx() -> ToolContext {
    ToolContext::new(RunId::generate(), ToolCallId::generate())
}

/// The test server listens on 127.0.0.1, which only `Unrestricted` reaches.
fn local() -> HttpFetchBuilder {
    HttpFetch::builder()
        .network_access(NetworkAccess::Unrestricted)
        .allow_host("127.0.0.1")
}

async fn fetch(tool: &HttpFetch, url: &str) -> krusta_core::Result<Value> {
    tool.call(&ctx(), json!({ "url": url })).await
}

#[tokio::test]
async fn returns_status_content_type_and_text() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/page"))
        .respond_with(ResponseTemplate::new(200).set_body_raw("Olá, Krusta!", "text/plain"))
        .mount(&server)
        .await;
    let tool = local().build().unwrap();
    let out = fetch(&tool, &format!("{}/page", server.uri()))
        .await
        .unwrap();
    assert_eq!(
        out,
        json!({
            "url": format!("{}/page", server.uri()),
            "status": 200,
            "content_type": "text/plain",
            "content": "Olá, Krusta!",
            "truncated": false,
        })
    );
}

#[tokio::test]
async fn http_error_statuses_are_results() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(404).set_body_string("missing"))
        .mount(&server)
        .await;
    let tool = local().build().unwrap();
    let out = fetch(&tool, &server.uri()).await.unwrap();
    assert_eq!(out["status"], 404);
    assert_eq!(out["content"], "missing");
}

#[tokio::test]
async fn long_bodies_are_cut_to_max_chars() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/long"))
        .respond_with(ResponseTemplate::new(200).set_body_string("ação".repeat(1_000)))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/exact"))
        .respond_with(ResponseTemplate::new(200).set_body_string("ação"))
        .mount(&server)
        .await;
    let tool = local().max_chars(4).build().unwrap();

    let out = fetch(&tool, &format!("{}/long", server.uri()))
        .await
        .unwrap();
    assert_eq!(out["content"], "ação");
    assert_eq!(out["truncated"], true);

    let out = fetch(&tool, &format!("{}/exact", server.uri()))
        .await
        .unwrap();
    assert_eq!(out["content"], "ação");
    assert_eq!(out["truncated"], false);
}

#[tokio::test]
async fn the_default_limit_is_100_000_characters() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string("x".repeat(150_000)))
        .mount(&server)
        .await;
    let tool = local().build().unwrap();
    let out = fetch(&tool, &server.uri()).await.unwrap();
    assert_eq!(out["content"].as_str().unwrap().len(), 100_000);
    assert_eq!(out["truncated"], true);
}

#[tokio::test]
async fn public_access_refuses_the_local_server() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let tool = HttpFetch::new().unwrap();
    let port = server.address().port();
    for url in [
        server.uri(),
        format!("http://localhost:{port}/"),
        format!("http://[::ffff:127.0.0.1]:{port}/"),
    ] {
        let err = fetch(&tool, &url).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{url}: {err}");
    }
}

#[tokio::test]
async fn hosts_outside_the_allow_list_are_refused() {
    let tool = HttpFetch::builder()
        .allow_host("example.com")
        .build()
        .unwrap();
    let err = fetch(&tool, "https://example.org/").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(err.message().contains("allowed hosts"), "{err}");
}

#[tokio::test]
async fn invalid_urls_are_invalid_input() {
    let tool = HttpFetch::new().unwrap();
    for url in ["not a url", "/relative", "ftp://example.com/file"] {
        let err = fetch(&tool, url).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{url}");
    }
}

/// Mounts `/r0` .. `/r{count - 1}`, each redirecting to the next, and `/r{count}`, a page.
async fn redirect_chain(server: &MockServer, count: usize) {
    for hop in 0..count {
        Mock::given(method("GET"))
            .and(path(format!("/r{hop}")))
            .respond_with(
                ResponseTemplate::new(302).insert_header("location", format!("/r{}", hop + 1)),
            )
            .mount(server)
            .await;
    }
    Mock::given(method("GET"))
        .and(path(format!("/r{count}")))
        .respond_with(ResponseTemplate::new(200).set_body_string("end"))
        .mount(server)
        .await;
}

#[tokio::test]
async fn follows_up_to_five_redirects() {
    let server = MockServer::start().await;
    redirect_chain(&server, 5).await;
    let tool = local().build().unwrap();
    let out = fetch(&tool, &format!("{}/r0", server.uri())).await.unwrap();
    assert_eq!(out["content"], "end");
    assert_eq!(out["url"], format!("{}/r5", server.uri()));
}

#[tokio::test]
async fn a_sixth_redirect_is_an_error() {
    let server = MockServer::start().await;
    redirect_chain(&server, 6).await;
    let tool = local().build().unwrap();
    let err = fetch(&tool, &format!("{}/r0", server.uri()))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Tool);
    assert!(err.message().contains("more than 5 redirects"), "{err}");
}

#[tokio::test]
async fn every_redirect_is_checked() {
    let server = MockServer::start().await;
    let port = server.address().port();
    Mock::given(method("GET"))
        .and(path("/to-other-host"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("location", format!("http://localhost:{port}/secret")),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/secret"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let tool = local().build().unwrap();
    let err = fetch(&tool, &format!("{}/to-other-host", server.uri()))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Tool, "{err}");
    assert!(err.message().contains("redirect refused"), "{err}");
    assert!(err.message().contains("allowed hosts"), "{err}");
}

#[tokio::test]
async fn redirects_to_other_schemes_are_not_followed() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(302).insert_header("location", "file:///etc/passwd"))
        .mount(&server)
        .await;
    let tool = local().build().unwrap();
    let out = fetch(&tool, &server.uri()).await.unwrap();
    assert_eq!(out["status"], 302);
    assert_eq!(out["content"], "");
}

#[tokio::test]
async fn slow_responses_time_out() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(5)))
        .mount(&server)
        .await;
    let tool = local().timeout(Duration::from_millis(200)).build().unwrap();
    let err = fetch(&tool, &server.uri()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
}
