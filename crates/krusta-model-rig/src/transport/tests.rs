//! The bounded transport against local TCP servers: one that accepts and never answers,
//! one that answers with a body over the cap.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Instant;

use krusta_core::ErrorCode;
use krusta_core::connector::{
    EmbeddingModel, ModelInfo, ModelProvider, ModelRequest, ModelSettings,
};
use krusta_core::message::Message;
use rig_core::providers::openai::OpenAIConfig;

use super::*;
use crate::{RigEmbedding, RigModel};

fn limits(timeout: Duration, max_bytes: usize) -> HttpLimits {
    HttpLimits::new(timeout, NonZeroUsize::new(max_bytes).unwrap()).unwrap()
}

/// A server on a free local port that accepts every connection, reads the request and
/// never answers. Connections are held open until the process ends.
fn silent_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let mut held: Vec<TcpStream> = Vec::new();
        for stream in listener.incoming().flatten() {
            held.push(stream);
        }
    });
    format!("http://{addr}/v1")
}

/// A server that answers every request with `200` and a JSON body of `len` bytes.
fn large_body_server(len: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let mut buf = [0u8; 8192];
            let _ = stream.read(&mut buf);
            let body = format!("\"{}\"", "x".repeat(len - 2));
            let head = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {len}\r\n\r\n"
            );
            let _ = stream.write_all(head.as_bytes());
            let _ = stream.write_all(body.as_bytes());
        }
    });
    format!("http://{addr}/v1")
}

fn chat(base_url: &str, limits: HttpLimits) -> RigModel {
    let client = OpenAIConfig::new("k")
        .with_base_url(base_url)
        .connect(http_client(limits).unwrap());
    RigModel::new(
        client.chat("m"),
        ModelInfo {
            provider: "openai".into(),
            model: "m".into(),
        },
    )
}

fn embedding(base_url: &str, limits: HttpLimits) -> RigEmbedding {
    let client = OpenAIConfig::new("k")
        .with_base_url(base_url)
        .connect(http_client(limits).unwrap());
    RigEmbedding::new(
        client.embedding("e", Some(3)),
        ModelInfo {
            provider: "openai".into(),
            model: "e".into(),
        },
        3,
    )
    .unwrap()
}

fn request() -> ModelRequest {
    ModelRequest {
        system: None,
        messages: vec![Message::user("hi")],
        tools: vec![],
        output_schema: None,
        settings: ModelSettings::default(),
    }
}

#[tokio::test]
async fn generate_on_a_silent_server_times_out() {
    let started = Instant::now();
    let model = chat(&silent_server(), limits(Duration::from_millis(300), 1024));
    let err = model.generate(&request()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn embed_on_a_silent_server_times_out() {
    let model = embedding(&silent_server(), limits(Duration::from_millis(300), 1024));
    let err = model.embed(&["hi".to_owned()]).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
}

#[tokio::test]
async fn a_body_over_the_cap_is_a_model_error() {
    let model = chat(
        &large_body_server(2048),
        limits(Duration::from_secs(30), 1024),
    );
    let err = model.generate(&request()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model, "{err}");
    assert!(err.message().contains("1024 bytes"), "{err}");
}

#[test]
fn zero_or_overlong_timeouts_are_invalid_input() {
    for timeout in [Duration::ZERO, MAX_REQUEST_TIMEOUT + Duration::from_secs(1)] {
        let err = HttpLimits::new(timeout, NonZeroUsize::MIN).unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
    }
    assert!(HttpLimits::new(MAX_REQUEST_TIMEOUT, NonZeroUsize::MIN).is_ok());
}

#[test]
fn check_length_refuses_an_announced_body_over_the_cap() {
    let mut headers = HeaderMap::new();
    let max = NonZeroUsize::new(10).unwrap();
    assert!(check_length(&headers, max).is_ok());
    headers.insert("content-length", "10".parse().unwrap());
    assert!(check_length(&headers, max).is_ok());
    headers.insert("content-length", "11".parse().unwrap());
    assert!(check_length(&headers, max).is_err());
}
