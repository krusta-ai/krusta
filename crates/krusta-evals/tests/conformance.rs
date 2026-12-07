//! Every built-in scorer passes the `Scorer` conformance suite (`krusta_testkit::scorer`).

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use krusta_core::connector::{FinishReason, ModelInfo, ModelProvider, ModelRequest, ModelResponse};
use krusta_core::id::ToolName;
use krusta_core::message::Message;
use krusta_core::run::Usage;
use krusta_core::score::{ScoreInput, ScoreValue, Scorer};
use krusta_core::{Error, ErrorBody, ErrorCode, Result, async_trait};
use krusta_evals::judge::{JudgeConfig, ScaleAnchor, ScoreScale};
use krusta_evals::{checks, judges, text};
use krusta_testkit::scorer::run_all;
use serde_json::json;

/// A judge model that always gives the same answer, or always fails.
struct Fixed(std::result::Result<String, ErrorBody>);

#[async_trait]
impl ModelProvider for Fixed {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "fixed".into(),
            model: "judge".into(),
        }
    }

    async fn generate(&self, _: &ModelRequest) -> Result<ModelResponse> {
        // Not ready on the first poll, so the suite's drop check drops a running score.
        tokio::task::yield_now().await;
        let text = self.0.clone().map_err(Error::from)?;
        Ok(ModelResponse {
            message: Message::assistant(text),
            finish_reason: FinishReason::Stop,
            usage: Usage::default(),
        })
    }
}

fn judge(answer: Result<String>) -> JudgeConfig {
    JudgeConfig::builder(Arc::new(Fixed(answer.map_err(|err| err.to_body()))))
        .backoff(std::time::Duration::from_millis(1))
        .build()
        .unwrap()
}

/// Runs a scorer must cope with: answered or not, with or without expected answer,
/// context and tools.
fn runs() -> Vec<ScoreInput> {
    let search = ToolName::from_static("search");
    vec![
        ScoreInput::builder()
            .user("How do I get a refund?")
            .tool_call(search.clone(), json!({"query": "refund"}))
            .tool_result(json!("Billing > Invoices"))
            .assistant("Request it from Billing > Invoices within 30 days.")
            .expected("Request it from Billing > Invoices.")
            .context("Refunds are requested from Billing > Invoices within 30 days.")
            .build()
            .unwrap(),
        ScoreInput::builder()
            .user("Hello")
            .assistant("")
            .build()
            .unwrap(),
        ScoreInput::builder()
            .user("Search, please")
            .tool_call(search, json!({}))
            .tool_error(json!("down"))
            .assistant("The search is down.")
            .next_turn()
            .user("Thanks")
            .assistant("You're welcome.")
            .build()
            .unwrap(),
    ]
}

#[tokio::test]
async fn checks_follow_the_contract() {
    let search = ToolName::from_static("search");
    let scorers: Vec<Box<dyn Scorer>> = vec![
        Box::new(checks::includes("Billing")),
        Box::new(checks::excludes("sorry")),
        Box::new(checks::equals("You're welcome.")),
        Box::new(checks::matches(r"\d+ days").unwrap()),
        Box::new(checks::equals_expected()),
        Box::new(checks::similarity(
            "Request a refund",
            ScoreValue::try_from(0.5).unwrap(),
        )),
        Box::new(checks::called_tool(search.clone())),
        Box::new(checks::did_not_call(search.clone())),
        Box::new(checks::tool_order([search]).unwrap()),
        Box::new(checks::max_tool_calls(1)),
        Box::new(checks::used_no_tools()),
        Box::new(checks::no_tool_errors()),
    ];
    for scorer in &scorers {
        run_all(scorer.as_ref(), &runs()).await;
    }
}

#[tokio::test]
async fn text_scorers_follow_the_contract() {
    run_all(&text::content_similarity(), &runs()).await;
    run_all(&text::textual_difference(), &runs()).await;
    run_all(&text::keyword_coverage(["refund", "invoices"]), &runs()).await;
    run_all(&text::tone_consistency(), &runs()).await;
}

#[tokio::test]
async fn judge_scorers_follow_the_contract() {
    let verdicts =
        || Ok(json!({"verdicts": [{"item": "x", "verdict": "yes", "reason": "fits"}]}).to_string());
    run_all(&judges::answer_relevancy(judge(verdicts())), &runs()).await;
    let scale = ScoreScale::new(1.0, 5.0, vec![ScaleAnchor::new(5.0, "perfect")]).unwrap();
    let rubric = judges::rubric(
        judge(Ok(json!({"value": 4, "reason": "good"}).to_string())),
        "Is it helpful?",
        &scale,
    );
    run_all(&rubric, &runs()).await;
    // A model that rejects the request, answers nonsense or is down never makes a
    // scorer fail with `invalid_input`: all three end as `model` (rule 31).
    for answer in [
        Err(Error::invalid_input("context too long")),
        Ok("no JSON here".to_owned()),
        Err(Error::model("down")),
    ] {
        let scorer = judges::faithfulness(judge(answer));
        run_all(&scorer, &runs()).await;
        let err = scorer.score(&runs()[0]).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Model, "{err}");
    }
}
