//! `ask_user` inside an agent run: the question suspends the run and the answer resumes it.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use krusta_agent::{Agent, GenerateOptions, StopReason};
use krusta_core::connector::{FinishReason, ModelInfo, ModelProvider, ModelRequest, ModelResponse};
use krusta_core::id::{ToolCallId, ToolName};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::run::Usage;
use krusta_core::tool::{ToolApprovalResponse, ToolCallApproval};
use krusta_core::{Error, Result, async_trait};
use krusta_tools::AskUser;
use serde_json::{Value, json};

/// Asks `ask_user` once with `arguments`, then answers "Done." and records every request.
struct Scripted {
    script: Mutex<VecDeque<ModelResponse>>,
    requests: Mutex<Vec<ModelRequest>>,
}

impl Scripted {
    fn new(arguments: Value) -> Arc<Self> {
        let call = ModelResponse {
            message: Message::new(
                Role::Assistant,
                vec![ContentPart::ToolCall {
                    call_id: ToolCallId::try_from("q1").unwrap(),
                    name: ToolName::from_static("ask_user"),
                    arguments,
                }],
            ),
            finish_reason: FinishReason::ToolCalls,
            usage: Usage::default(),
        };
        let done = ModelResponse {
            message: Message::assistant("Done."),
            finish_reason: FinishReason::Stop,
            usage: Usage::default(),
        };
        Arc::new(Self {
            script: Mutex::new([call, done].into()),
            requests: Mutex::new(Vec::new()),
        })
    }

    /// The result the model received for the question, from its second request.
    fn answer_seen(&self) -> (Value, bool) {
        let requests = self.requests.lock().unwrap();
        requests[1]
            .messages
            .iter()
            .flat_map(|message| &message.content)
            .find_map(|part| match part {
                ContentPart::ToolResult {
                    output, is_error, ..
                } => Some((output.clone(), *is_error)),
                _ => None,
            })
            .unwrap()
    }
}

#[async_trait]
impl ModelProvider for Scripted {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "fake".into(),
            model: "scripted".into(),
        }
    }

    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
        self.requests.lock().unwrap().push(request.clone());
        self.script
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| Error::internal("script exhausted"))
    }
}

async fn ask(arguments: Value, answer: ToolCallApproval) -> Arc<Scripted> {
    let model = Scripted::new(arguments.clone());
    let agent = Agent::builder("asker")
        .model_arc(Arc::clone(&model) as _)
        .tool(AskUser)
        .build()
        .unwrap();
    let output = agent
        .generate("Plan my week", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.stop, StopReason::Suspended);
    // The suspend payload carries the structured question.
    let pending = output.approval.unwrap();
    assert_eq!(pending.calls[0].name.as_str(), "ask_user");
    assert_eq!(pending.calls[0].arguments, arguments);

    let resumed = agent
        .resume(
            &output.run.id,
            // `answer` decides the only pending call; the top-level decision covers none.
            ToolApprovalResponse {
                approved: true,
                reason: None,
                calls: vec![answer],
            },
        )
        .await
        .unwrap();
    assert_eq!(resumed.text, "Done.");
    model
}

fn answer(output: Value) -> ToolCallApproval {
    ToolCallApproval {
        call_id: ToolCallId::try_from("q1").unwrap(),
        approved: true,
        reason: None,
        output: Some(output),
        arguments: None,
    }
}

#[tokio::test]
async fn free_text_answer_reaches_the_model() {
    let model = ask(json!({"question": "Your name?"}), answer(json!("Ana"))).await;
    assert_eq!(model.answer_seen(), (json!("Ana"), false));
}

#[tokio::test]
async fn single_select_answer_reaches_the_model() {
    let question = json!({
        "question": "Which plan?",
        "options": [{"label": "Free"}, {"label": "Pro", "recommended": true}],
    });
    let model = ask(question, answer(json!("Pro"))).await;
    assert_eq!(model.answer_seen(), (json!("Pro"), false));
}

#[tokio::test]
async fn multi_select_answer_with_a_custom_choice_reaches_the_model() {
    let question = json!({
        "question": "Which days?",
        "options": [{"label": "Mon"}, {"label": "Tue"}],
        "selection_mode": "multi_select",
    });
    let model = ask(question, answer(json!(["Mon", "Saturday morning"]))).await;
    assert_eq!(
        model.answer_seen(),
        (json!(["Mon", "Saturday morning"]), false)
    );
}

#[tokio::test]
async fn a_declined_question_tells_the_model_nobody_answered() {
    let declined = ToolCallApproval {
        call_id: ToolCallId::try_from("q1").unwrap(),
        approved: false,
        reason: Some("rather not say".into()),
        output: None,
        arguments: None,
    };
    let model = ask(json!({"question": "Your age?"}), declined).await;
    let (output, is_error) = model.answer_seen();
    assert!(is_error);
    assert!(output.to_string().contains("rather not say"), "{output}");
}

#[tokio::test]
async fn a_malformed_question_goes_back_to_the_model_without_suspending() {
    let model = Scripted::new(json!({"question": "Which days?", "selection_mode": "multi_select"}));
    let agent = Agent::builder("asker")
        .model_arc(Arc::clone(&model) as _)
        .tool(AskUser)
        .build()
        .unwrap();
    let output = agent
        .generate("Plan my week", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.stop, StopReason::Finished);
    assert!(output.approval.is_none());
    let (result, is_error) = model.answer_seen();
    assert!(is_error);
    assert_eq!(result["error"]["code"], "invalid_input", "{result}");
}
