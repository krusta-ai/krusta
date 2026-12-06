//! A scripted fake `ModelProvider` and small tools for the agent tests.

#![allow(
    dead_code,
    unreachable_pub,
    reason = "shared helpers; each test uses a subset"
)]
#![expect(
    clippy::unwrap_used,
    clippy::unnecessary_wraps,
    reason = "tests fail loudly on errors; helpers mirror the trait signatures"
)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_core::stream::BoxStream;
use futures_util::StreamExt;
use krusta_core::connector::{
    FinishReason, ModelEvent, ModelInfo, ModelProvider, ModelRequest, ModelResponse,
};
use krusta_core::id::{ToolCallId, ToolName};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::run::Usage;
use krusta_core::tool::{Tool, ToolContext, ToolSpec};
use krusta_core::{Error, ErrorCode, Result, async_trait};
use serde_json::{Value, json};

/// Answers each request with the next scripted response and records every request.
pub struct ScriptedModel {
    script: Mutex<VecDeque<Result<ModelResponse>>>,
    requests: Mutex<Vec<ModelRequest>>,
    reject_output_schema: bool,
}

impl ScriptedModel {
    pub fn new(script: impl IntoIterator<Item = Result<ModelResponse>>) -> Arc<Self> {
        Arc::new(Self {
            script: Mutex::new(script.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
            reject_output_schema: false,
        })
    }

    /// Like `new`, but answers `unsupported` to any request with an `output_schema`.
    pub fn rejecting_output_schema(
        script: impl IntoIterator<Item = Result<ModelResponse>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            script: Mutex::new(script.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
            reject_output_schema: true,
        })
    }

    pub fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl ModelProvider for ScriptedModel {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "fake".into(),
            model: "scripted".into(),
        }
    }

    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
        self.requests.lock().unwrap().push(request.clone());
        if self.reject_output_schema && request.output_schema.is_some() {
            return Err(Error::unsupported("output_schema"));
        }
        self.script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(Error::internal("script exhausted")))
    }
}

pub fn usage(input_tokens: u64, output_tokens: u64) -> Usage {
    Usage {
        input_tokens,
        output_tokens,
    }
}

/// A final text answer.
pub fn text(text: &str) -> Result<ModelResponse> {
    Ok(ModelResponse {
        message: Message::assistant(text),
        finish_reason: FinishReason::Stop,
        usage: usage(10, 2),
    })
}

/// An answer that asks for tools: `(call id, tool name, arguments)`.
pub fn calls(calls: &[(&str, &str, Value)]) -> Result<ModelResponse> {
    let content = calls
        .iter()
        .map(|(id, name, arguments)| ContentPart::ToolCall {
            call_id: ToolCallId::try_from(*id).unwrap(),
            name: ToolName::try_from(*name).unwrap(),
            arguments: arguments.clone(),
        })
        .collect();
    Ok(ModelResponse {
        message: Message::new(Role::Assistant, content),
        finish_reason: FinishReason::ToolCalls,
        usage: usage(5, 1),
    })
}

/// The `ToolResult` parts of a message, as `(call id, output, is_error)`.
pub fn results(message: &Message) -> Vec<(String, Value, bool)> {
    message
        .content
        .iter()
        .filter_map(|part| match part {
            ContentPart::ToolResult {
                call_id,
                output,
                is_error,
            } => Some((call_id.to_string(), output.clone(), *is_error)),
            _ => None,
        })
        .collect()
}

fn spec(name: &str) -> ToolSpec {
    ToolSpec {
        name: ToolName::try_from(name).unwrap(),
        description: format!("Test tool `{name}`."),
        input_schema: json!({"type": "object"}),
        output_schema: None,
        requires_approval: false,
    }
}

/// Returns `{"echo": <input>}` after an optional delay, and records each context.
pub struct Echo {
    pub name: &'static str,
    pub delay: Duration,
    pub contexts: Mutex<Vec<ToolContext>>,
}

impl Echo {
    pub fn new(name: &'static str) -> Arc<Self> {
        Self::slow(name, Duration::ZERO)
    }

    pub fn slow(name: &'static str, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            name,
            delay,
            contexts: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Tool for Echo {
    fn spec(&self) -> ToolSpec {
        spec(self.name)
    }

    async fn call(&self, ctx: &ToolContext, input: Value) -> Result<Value> {
        self.contexts.lock().unwrap().push(ctx.clone());
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        Ok(json!({"echo": input}))
    }
}

/// Never completes: the run stays inside its tool call until it is dropped.
pub struct Pending(pub &'static str);

#[async_trait]
impl Tool for Pending {
    fn spec(&self) -> ToolSpec {
        spec(self.0)
    }

    async fn call(&self, _ctx: &ToolContext, _input: Value) -> Result<Value> {
        std::future::pending().await
    }
}

/// Always fails with a `tool` error.
pub struct Failing;

#[async_trait]
impl Tool for Failing {
    fn spec(&self) -> ToolSpec {
        spec("fails")
    }

    async fn call(&self, _ctx: &ToolContext, _input: Value) -> Result<Value> {
        Err(Error::tool("disk full"))
    }
}

/// Waits until `parties` calls are running at the same time, then sleeps `delay`.
pub struct Rendezvous {
    pub name: &'static str,
    pub barrier: Arc<tokio::sync::Barrier>,
    pub delay: Duration,
}

#[async_trait]
impl Tool for Rendezvous {
    fn spec(&self) -> ToolSpec {
        spec(self.name)
    }

    async fn call(&self, _ctx: &ToolContext, _input: Value) -> Result<Value> {
        self.barrier.wait().await;
        tokio::time::sleep(self.delay).await;
        Ok(json!(self.name))
    }
}

/// Streams one text delta, then never finishes. Sets `dropped` when its stream is dropped.
pub struct Hanging {
    pub dropped: Arc<AtomicBool>,
}

struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl ModelProvider for Hanging {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "fake".into(),
            model: "hanging".into(),
        }
    }

    async fn generate(&self, _request: &ModelRequest) -> Result<ModelResponse> {
        let _guard = SetOnDrop(Arc::clone(&self.dropped));
        futures_util::future::pending().await
    }

    async fn stream(
        &self,
        _request: &ModelRequest,
    ) -> Result<BoxStream<'static, Result<ModelEvent>>> {
        let guard = SetOnDrop(Arc::clone(&self.dropped));
        let first =
            futures_util::stream::once(async { Ok(ModelEvent::TextDelta { text: "Hi".into() }) });
        Ok(first
            .chain(futures_util::stream::pending())
            .map(move |event| {
                let _keep = &guard;
                event
            })
            .boxed())
    }
}

/// Always fails with the given code and message.
pub struct FailingWith {
    pub name: &'static str,
    pub code: ErrorCode,
    pub message: &'static str,
}

#[async_trait]
impl Tool for FailingWith {
    fn spec(&self) -> ToolSpec {
        spec(self.name)
    }

    async fn call(&self, _ctx: &ToolContext, _input: Value) -> Result<Value> {
        Err(Error::new(self.code, self.message))
    }
}

/// Records how many of its calls run at the same time, at most.
pub struct Counting {
    running: std::sync::atomic::AtomicUsize,
    pub peak: std::sync::atomic::AtomicUsize,
}

impl Counting {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            running: std::sync::atomic::AtomicUsize::new(0),
            peak: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

#[async_trait]
impl Tool for Counting {
    fn spec(&self) -> ToolSpec {
        spec("count")
    }

    async fn call(&self, _ctx: &ToolContext, input: Value) -> Result<Value> {
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        // Yield a few times so every call the loop allows is started before any finishes.
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        self.running.fetch_sub(1, Ordering::SeqCst);
        Ok(input)
    }
}
