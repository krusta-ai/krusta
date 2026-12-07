use krusta_core::ErrorCode;
use krusta_core::connector::EmbeddingModel;
use rig_core::http_client::StatusCode;
use rig_core::providers::gemini::GeminiConfig;
use rig_core::providers::ollama::OllamaConfig;
use rig_core::providers::openai::OpenAIConfig;
use rig_core::test_utils::{
    MockEmbeddings, MockHttpResponse, RecordingHttpClient, SequencedHttpClient,
};
use serde_json::{Value, json};

use super::*;

fn texts(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

fn body(http: &RecordingHttpClient) -> Value {
    let requests = http.requests();
    assert_eq!(requests.len(), 1, "exactly one request");
    serde_json::from_slice(&requests[0].body).unwrap()
}

fn openai_reply(vectors: &[Vec<f64>]) -> String {
    let data: Vec<Value> = vectors
        .iter()
        .enumerate()
        .map(|(index, v)| json!({"object": "embedding", "embedding": v, "index": index}))
        .collect();
    json!({
        "object": "list",
        "data": data,
        "model": "text-embedding-3-small",
        "usage": {"prompt_tokens": 2, "total_tokens": 2}
    })
    .to_string()
}

fn openai(http: &RecordingHttpClient, dimensions: Option<usize>) -> RigEmbedding {
    RigEmbedding::openai_on(
        &OpenAIConfig::new("sk-test").connect(http.clone()),
        "text-embedding-3-small",
        dimensions,
    )
    .unwrap()
}

#[tokio::test]
async fn openai_sends_inputs_and_returns_vectors_in_order() {
    let http = RecordingHttpClient::new(openai_reply(&[vec![0.5, 0.25], vec![-1.0, 2.0]]));
    let model = openai(&http, Some(2));

    let vectors = model.embed(&texts(&["first", "second"])).await.unwrap();

    assert_eq!(vectors, vec![vec![0.5_f32, 0.25], vec![-1.0, 2.0]]);
    let request = &http.requests()[0];
    assert!(request.uri.ends_with("/embeddings"), "{}", request.uri);
    assert_eq!(
        body(&http),
        json!({"input": ["first", "second"], "model": "text-embedding-3-small", "dimensions": 2})
    );
}

#[test]
fn openai_reports_info_and_known_width() {
    let model = openai(&RecordingHttpClient::new("{}"), None);
    assert_eq!(model.dimensions(), 1536);
    assert_eq!(
        model.info(),
        ModelInfo {
            provider: "openai".to_owned(),
            model: "text-embedding-3-small".to_owned()
        }
    );
}

#[test]
fn a_zero_width_is_invalid_input() {
    let info = ModelInfo {
        provider: "mock".to_owned(),
        model: "mock".to_owned(),
    };
    let err = RigEmbedding::new(MockEmbeddings::model(), info, 0).unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(err.message().contains("`mock`"), "{err}");
}

#[test]
fn unknown_width_must_be_given() {
    let http = RecordingHttpClient::new("{}");
    let err = RigEmbedding::ollama_on(&OllamaConfig::new().connect(http.clone()), "my-model", None)
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let model =
        RigEmbedding::ollama_on(&OllamaConfig::new().connect(http), "my-model", Some(42)).unwrap();
    assert_eq!(model.dimensions(), 42);
}

#[tokio::test]
async fn empty_input_sends_nothing() {
    let http = RecordingHttpClient::new(openai_reply(&[]));
    let model = openai(&http, None);

    let vectors = model.embed(&[]).await.unwrap();

    assert_eq!(vectors, Vec::<Vec<f32>>::new());
    assert_eq!(http.requests().len(), 0);
}

#[tokio::test]
async fn wrong_width_is_an_error() {
    // No declared width, so Rig does not check it: the adapter must.
    let http = RecordingHttpClient::new(openai_reply(&[vec![0.5, 0.25]]));
    let model = openai(&http, None);

    let err = model.embed(&texts(&["first"])).await.unwrap_err();

    assert_eq!(err.code(), ErrorCode::Model, "{err}");
    assert!(err.message().contains("expected 1536"), "{err}");
}

#[tokio::test]
async fn wrong_width_from_any_rig_model_is_an_error() {
    // The mock embeds every text to 10 dimensions.
    let model = RigEmbedding::new(
        MockEmbeddings::model(),
        ModelInfo {
            provider: "mock".to_owned(),
            model: "mock".to_owned(),
        },
        8,
    )
    .unwrap();
    let err = model.embed(&texts(&["a"])).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model, "{err}");
}

#[tokio::test]
async fn missing_vectors_are_an_error() {
    let http = RecordingHttpClient::new(openai_reply(&[vec![0.5, 0.25]]));
    let model = openai(&http, Some(2));

    let err = model.embed(&texts(&["first", "second"])).await.unwrap_err();

    assert_eq!(err.code(), ErrorCode::Model, "{err}");
}

#[tokio::test]
async fn gemini_splits_requests_at_100_and_keeps_order() {
    let reply = |range: std::ops::Range<usize>| {
        let embeddings: Vec<Value> = range.map(|i| json!({"values": [i, 0]})).collect();
        MockHttpResponse::success(json!({ "embeddings": embeddings }).to_string())
    };
    let http = SequencedHttpClient::new([reply(0..100), reply(100..101)]);
    let model = RigEmbedding::gemini_on(
        &GeminiConfig::new("key").connect(http.clone()),
        "gemini-embedding-001",
        Some(2),
    )
    .unwrap();
    assert_eq!(model.info().provider, "gcp.gemini");
    let inputs: Vec<String> = (0..101).map(|i| format!("text {i}")).collect();

    let vectors = model.embed(&inputs).await.unwrap();

    #[expect(clippy::cast_precision_loss, reason = "small test values fit exactly")]
    let expected: Vec<Vec<f32>> = (0..101).map(|i| vec![i as f32, 0.0]).collect();
    assert_eq!(vectors, expected);
    let requests = http.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests[0]
            .uri
            .ends_with("/v1beta/models/gemini-embedding-001:batchEmbedContents"),
        "{}",
        requests[0].uri
    );
    let first: Value = serde_json::from_slice(&requests[0].body).unwrap();
    assert_eq!(first["requests"].as_array().unwrap().len(), 100);
    assert_eq!(
        first["requests"][0],
        json!({
            "model": "models/gemini-embedding-001",
            "content": {"parts": [{"text": "text 0"}]},
            "output_dimensionality": 2
        })
    );
    let second: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(
        second["requests"][0]["content"]["parts"][0]["text"],
        "text 100"
    );
}

#[tokio::test]
async fn ollama_sends_inputs_to_api_embed() {
    let http = RecordingHttpClient::new(
        r#"{"model":"all-minilm","embeddings":[[0.5,-0.25]],"prompt_eval_count":3}"#,
    );
    let model = RigEmbedding::ollama_on(
        &OllamaConfig::new()
            .with_base_url("http://ollama.test:11434")
            .connect(http.clone()),
        "all-minilm",
        Some(2),
    )
    .unwrap();
    assert_eq!(model.info().provider, "ollama");

    let vectors = model.embed(&texts(&["hello"])).await.unwrap();

    assert_eq!(vectors, vec![vec![0.5_f32, -0.25]]);
    assert_eq!(http.requests()[0].uri, "http://ollama.test:11434/api/embed");
    let sent = body(&http);
    assert_eq!(sent["model"], "all-minilm");
    assert_eq!(sent["input"], json!(["hello"]));
}

async fn openai_error(status: StatusCode) -> krusta_core::Error {
    let http = RecordingHttpClient::with_error(status, r#"{"error":{"message":"nope"}}"#);
    openai(&http, None)
        .embed(&texts(&["first"]))
        .await
        .unwrap_err()
}

#[tokio::test]
async fn provider_errors_map_to_krusta_codes() {
    assert_eq!(
        openai_error(StatusCode::UNAUTHORIZED).await.code(),
        ErrorCode::Unauthorized
    );
    assert_eq!(
        openai_error(StatusCode::TOO_MANY_REQUESTS).await.code(),
        ErrorCode::RateLimited
    );
    assert_eq!(
        openai_error(StatusCode::BAD_REQUEST).await.code(),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        openai_error(StatusCode::SERVICE_UNAVAILABLE).await.code(),
        ErrorCode::Backend
    );
}

#[test]
fn debug_hides_the_key() {
    let model = openai(&RecordingHttpClient::new("{}"), None);
    assert!(!format!("{model:?}").contains("sk-test"));
}

#[test]
fn empty_key_model_or_base_url_is_invalid_input() {
    for result in [
        RigEmbedding::openai("", "text-embedding-3-small", None),
        RigEmbedding::openai("  ", "text-embedding-3-small", None),
        RigEmbedding::openai("k", "", Some(8)),
        RigEmbedding::gemini("", "gemini-embedding-001", None),
        RigEmbedding::gemini("k", " ", Some(8)),
        RigEmbedding::ollama("", "nomic-embed-text", None),
        RigEmbedding::ollama("http://localhost:11434", "", Some(8)),
    ] {
        let error = result.unwrap_err();
        assert_eq!(error.code(), ErrorCode::InvalidInput);
        assert!(error.message().contains("must not be empty"), "{error}");
    }
}

#[test]
fn an_empty_model_is_refused_on_any_client() {
    // The `_from_env` constructors share these with an environment client.
    let http = RecordingHttpClient::new("{}");
    let openai = RigEmbedding::openai_on(
        &OpenAIConfig::new("sk-test").connect(http.clone()),
        "",
        Some(8),
    );
    let gemini =
        RigEmbedding::gemini_on(&GeminiConfig::new("k").connect(http.clone()), "", Some(8));
    let ollama = RigEmbedding::ollama_on(&OllamaConfig::new().connect(http.clone()), "", Some(8));
    for result in [openai, gemini, ollama] {
        assert_eq!(result.unwrap_err().code(), ErrorCode::InvalidInput);
    }
    assert_eq!(http.requests().len(), 0);
}

#[test]
fn blank_key_from_the_environment_is_invalid_input() {
    for (result, var) in [
        (
            RigEmbedding::openai_from_env_config(OpenAIConfig::new(""), "m", Some(8)),
            "OPENAI_API_KEY",
        ),
        (
            RigEmbedding::gemini_from_env_config(GeminiConfig::new(" "), "m", Some(8)),
            "GEMINI_API_KEY",
        ),
    ] {
        let error = result.unwrap_err();
        assert_eq!(error.code(), ErrorCode::InvalidInput);
        assert!(error.message().contains(var), "{error}");
    }
}
