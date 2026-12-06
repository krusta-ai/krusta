//! Cost of the tool loop with a large history: a run of several steps (each one a tool
//! call) over a conversation of a few hundred messages, with a dozen tools, through
//! `generate` (events discarded) and `stream` (events sent to the channel).
//!
//! The model is a fake that answers at once, so the numbers measure the agent itself.
//! Run with `cargo bench -p krusta-agent`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    missing_docs,
    reason = "benchmark code: a failure should stop the run, and nothing here is public API"
)]

use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions};
use krusta_core::connector::{FinishReason, ModelInfo, ModelProvider, ModelRequest, ModelResponse};
use krusta_core::id::{ToolCallId, ToolName};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::run::Usage;
use krusta_core::tool::{Tool, ToolContext, ToolSpec};
use krusta_core::{Result, async_trait};
use serde_json::{Value, json};

/// Model calls per run: `STEPS - 1` tool calls, then a text answer.
const STEPS: usize = 10;
/// Messages in the input (the "history").
const HISTORY: usize = 500;
/// Tools registered on the agent.
const TOOLS: usize = 12;

/// Asks for the `tool_0` tool on every call but the last one of each run.
struct Looping {
    calls: AtomicUsize,
}

#[async_trait]
impl ModelProvider for Looping {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "fake".into(),
            model: "looping".into(),
        }
    }

    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
        black_box(request.messages.len());
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        let usage = Usage {
            input_tokens: 10,
            output_tokens: 2,
        };
        if call % STEPS == STEPS - 1 {
            return Ok(ModelResponse {
                message: Message::assistant("done"),
                finish_reason: FinishReason::Stop,
                usage,
            });
        }
        let part = ContentPart::ToolCall {
            call_id: ToolCallId::try_from(format!("call_{call}")).unwrap(),
            name: ToolName::try_from("tool_0").unwrap(),
            arguments: json!({"query": "the weather in Recife today"}),
        };
        Ok(ModelResponse {
            message: Message::new(Role::Assistant, vec![part]),
            finish_reason: FinishReason::ToolCalls,
            usage,
        })
    }
}

/// Returns its input.
struct Echo {
    name: String,
}

#[async_trait]
impl Tool for Echo {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: ToolName::try_from(self.name.as_str()).unwrap(),
            description: format!("Looks things up in the `{}` index. ", self.name).repeat(8),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "What to look for."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 100},
                },
                "required": ["query"],
            }),
            output_schema: None,
            requires_approval: false,
        }
    }

    async fn call(&self, _ctx: &ToolContext, input: Value) -> Result<Value> {
        Ok(json!({"echo": input}))
    }
}

fn agent() -> Agent {
    let tools = (0..TOOLS).map(|i| {
        Arc::new(Echo {
            name: format!("tool_{i}"),
        }) as Arc<dyn Tool>
    });
    Agent::builder("bench")
        .model(Looping {
            calls: AtomicUsize::new(0),
        })
        .instructions("You are a helpful assistant.")
        .tools(tools)
        .max_steps(std::num::NonZeroU32::new(u32::try_from(STEPS).unwrap()).unwrap())
        .build()
        .unwrap()
}

fn history() -> Vec<Message> {
    let text = "Lorem ipsum dolor sit amet, consectetur adipiscing elit. ".repeat(10);
    (0..HISTORY)
        .map(|i| {
            if i % 2 == 0 {
                Message::user(format!("{i}: {text}"))
            } else {
                Message::assistant(format!("{i}: {text}"))
            }
        })
        .collect()
}

fn run_loop(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let agent = agent();
    let history = history();
    let mut group = c.benchmark_group("run_loop");
    group.bench_function("generate", |b| {
        b.iter_batched(
            || history.clone(),
            |input| {
                let output = rt
                    .block_on(agent.generate(input, GenerateOptions::default()))
                    .unwrap();
                assert_eq!(output.steps.len(), STEPS);
                output
            },
            BatchSize::SmallInput,
        );
    });
    group.bench_function("stream", |b| {
        b.iter_batched(
            || history.clone(),
            |input| {
                rt.block_on(async {
                    let mut stream = agent.stream(input, GenerateOptions::default());
                    let mut events = 0_usize;
                    while let Some(event) = stream.next().await {
                        black_box(&event);
                        events += 1;
                    }
                    events
                })
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

criterion_group!(benches, run_loop);
criterion_main!(benches);
