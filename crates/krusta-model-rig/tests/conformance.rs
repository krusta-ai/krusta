//! The `krusta-testkit` suites against `RigModel` and `RigEmbedding`, over a faked HTTP
//! transport. No network.

#![allow(
    clippy::unwrap_used,
    reason = "test helpers panic on failure on purpose"
)]

use std::future::Future;

use futures_util::StreamExt;
use krusta_core::connector::{ModelEvent, ModelInfo, ModelProvider};
use krusta_model_rig::{RigEmbedding, RigModel};
use rig_core::http_client::{
    self, Bytes, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
};
use rig_core::providers::anthropic::AnthropicConfig;
use rig_core::providers::openai::OpenAIConfig;
use rig_core::test_utils::{MockHttpResponse, MockStreamingClient, SequencedHttpClient};
use rig_core::wasm_compat::WasmCompatSend;
use serde_json::{Value, json};

/// An HTTP transport that answers unary requests with `answer(request body)` as JSON, and
/// streaming requests with the fixed server-sent events `sse`.
#[derive(Clone)]
struct Fake {
    answer: fn(&Value) -> Value,
    sse: MockStreamingClient,
}

impl Fake {
    fn new(answer: fn(&Value) -> Value, events: &[Value]) -> Self {
        let sse = events.iter().fold(String::new(), |mut sse, event| {
            sse.push_str("data: ");
            sse.push_str(&event.to_string());
            sse.push_str("\n\n");
            sse
        });
        Self {
            answer,
            sse: MockStreamingClient {
                sse_bytes: Bytes::from(sse),
            },
        }
    }
}

impl HttpClientExt for Fake {
    fn send(
        &self,
        req: Request<Bytes>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + WasmCompatSend + 'static
    {
        let body: Value = serde_json::from_slice(req.body()).unwrap();
        let reply = (self.answer)(&body).to_string();
        let http = SequencedHttpClient::new([MockHttpResponse::success_typed(
            Bytes::from(reply),
            "application/json",
        )]);
        async move { http.send(req).await }
    }

    fn send_multipart(
        &self,
        req: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + WasmCompatSend + 'static
    {
        // No scripted reply: answers 501.
        let http = SequencedHttpClient::default();
        async move { http.send_multipart(req).await }
    }

    fn send_streaming(
        &self,
        req: Request<Bytes>,
    ) -> impl Future<Output = http_client::Result<StreamingResponse>> + WasmCompatSend {
        self.sse.send_streaming(req)
    }
}

// --- ModelProvider --------------------------------------------------------------------

fn anthropic_message(_request: &Value) -> Value {
    json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-sonnet-4-6",
        "content": [{"type": "text", "text": "Hello."}],
        "stop_reason": "end_turn", "stop_sequence": null,
        "usage": {"input_tokens": 5, "output_tokens": 2}
    })
}

fn anthropic_start() -> [Value; 2] {
    [
        json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "content": [], "model": "claude-sonnet-4-6", "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 5, "output_tokens": 0}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
    ]
}

fn anthropic(http: Fake) -> RigModel {
    RigModel::new(
        AnthropicConfig::new("test-key")
            .connect(http)
            .completion("claude-sonnet-4-6"),
        ModelInfo {
            provider: "anthropic".into(),
            model: "claude-sonnet-4-6".into(),
        },
    )
}

#[tokio::test]
async fn rig_model_conforms() {
    let [start, block] = anthropic_start();
    let events = [
        start,
        block,
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hel"}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "lo."}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": 2}}),
        json!({"type": "message_stop"}),
    ];
    krusta_testkit::model::run_all(|| anthropic(Fake::new(anthropic_message, &events))).await;
}

#[tokio::test]
async fn a_failed_rig_stream_ends_with_one_error() {
    let [start, block] = anthropic_start();
    let events = [
        start,
        block,
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hel"}}),
        json!({"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}),
    ];
    let model = anthropic(Fake::new(anthropic_message, &events));
    let events: Vec<krusta_core::Result<ModelEvent>> = model
        .stream(&krusta_testkit::model::request())
        .await
        .unwrap()
        .collect()
        .await;
    krusta_testkit::model::assert_stream_contract(&events);
    assert!(events.last().unwrap().is_err(), "{events:?}");
}

// --- EmbeddingModel -------------------------------------------------------------------

const WIDTH: usize = 8;

/// Counts the bytes of `text` into `WIDTH` buckets: different texts, different vectors.
fn histogram(text: &str) -> Vec<f64> {
    let mut vector = vec![0.0; WIDTH];
    for byte in text.bytes() {
        vector[usize::from(byte) % WIDTH] += 1.0;
    }
    vector
}

/// An OpenAI embeddings reply with one histogram per input, in input order.
fn openai_embeddings(request: &Value) -> Value {
    let data: Vec<Value> = request["input"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, text)| {
            json!({"object": "embedding", "embedding": histogram(text.as_str().unwrap()), "index": index})
        })
        .collect();
    json!({
        "object": "list",
        "data": data,
        "model": "text-embedding-3-small",
        "usage": {"prompt_tokens": 2, "total_tokens": 2}
    })
}

#[tokio::test]
async fn rig_embedding_conforms() {
    krusta_testkit::embedding::run_all(|| {
        let client = OpenAIConfig::new("test-key").connect(Fake::new(openai_embeddings, &[]));
        RigEmbedding::new(
            client.embedding("text-embedding-3-small", Some(WIDTH)),
            ModelInfo {
                provider: "openai".into(),
                model: "text-embedding-3-small".into(),
            },
            WIDTH,
        )
    })
    .await;
}
