//! An eval of the support bot that runs in `cargo test` (RFC 0016).
//!
//! Both the bot and the judge use scripted models, so it needs no API key and gives the
//! same result on every run. `real_model_eval` runs the same cases against the model in
//! `KRUSTA_MODEL`; it is ignored by default.

use std::error::Error;
use std::sync::Arc;

use krusta::connector::ModelResponse;
use krusta::evals::eval::{self, Eval, EvalCase};
use krusta::evals::judge::JudgeConfig;
use krusta::evals::{checks, judges, text};
use krusta::memory::MemoryStore;
use krusta::prelude::*;
use krusta::runner::AgentRunner;
use krusta::score::{ScoreThreshold, ScoreValue};
use krusta::serde_json::json;
use krusta_example_common::{Scripted, model_from_env};
use krusta_example_support_bot::{INSTRUCTIONS, TicketDesk, support_bot};

/// The cases: a question the FAQ answers, and a problem that needs a ticket.
fn cases() -> Vec<EvalCase> {
    vec![
        EvalCase::new("refund", "How do I get a refund?")
            .expected("Request it from Billing > Invoices within 30 days."),
        EvalCase::new("broken", "My refund never arrived!")
            .turn("Thanks. What is the ticket id again?"),
    ]
}

/// The eval: no tool may fail, at most two tool calls per case, and the answers must be
/// relevant.
fn support_eval(bot: Arc<dyn AgentRunner>, judge: JudgeConfig) -> Result<Eval, Box<dyn Error>> {
    Ok(Eval::builder("support-bot")
        .target(eval::agent(bot).with_thread().with_system(INSTRUCTIONS))
        .cases(cases())
        .gate(checks::no_tool_errors())
        .gate(checks::max_tool_calls(2))
        .threshold(
            judges::answer_relevancy(judge),
            ScoreThreshold::at_least(ScoreValue::try_from(0.8)?),
        )
        .scorer(text::content_similarity())
        // The scripted models answer in order: one case at a time.
        .concurrency(std::num::NonZeroUsize::MIN)
        .build()?)
}

/// A judge answer that marks every statement relevant.
fn relevant(statement: &str) -> ModelResponse {
    Scripted::answer(
        &json!({"verdicts": [{"item": statement, "verdict": "yes", "reason": "answers the question"}]})
            .to_string(),
    )
}

#[tokio::test]
async fn support_bot_passes_its_eval() -> Result<(), Box<dyn Error>> {
    let bot_model = Scripted::new([
        // refund
        Scripted::call("search_faq", json!({"query": "refund"}))?,
        Scripted::answer("Request it from Billing > Invoices within 30 days."),
        // broken, turn 1
        Scripted::call(
            "open_ticket",
            json!({"summary": "Refund never arrived", "priority": "normal"}),
        )?,
        Scripted::answer("I opened ticket T-1 for you."),
        // broken, turn 2: the bot remembers the ticket from its memory.
        Scripted::answer("Your ticket id is T-1."),
    ]);
    let judge_model = Scripted::new([
        relevant("Request it from Billing > Invoices within 30 days."),
        relevant("Your ticket id is T-1."),
    ]);
    let desk = TicketDesk::new();
    let bot = support_bot(
        bot_model.clone(),
        Arc::new(MemoryStore::new()),
        desk.clone(),
    )?;
    let judge = JudgeConfig::builder(judge_model).build()?;

    let report = support_eval(Arc::new(bot), judge)?.run().await?;
    report.check()?;

    assert_eq!(
        report.verdict,
        Some(krusta::score::EvalVerdict::Passed),
        "{}",
        report.summary()
    );
    assert_eq!(desk.tickets()?.len(), 1);
    // With `with_thread`, the second turn sent only its own message: the history came
    // from the bot's memory.
    let requests = bot_model.requests()?;
    let last = requests.last().ok_or("the bot made no request")?;
    assert!(
        last.messages
            .iter()
            .any(|m| m.text().contains("I opened ticket T-1"))
    );
    Ok(())
}

#[tokio::test]
async fn a_failing_tool_fails_the_eval() -> Result<(), Box<dyn Error>> {
    let bot_model = Scripted::new([
        Scripted::answer("Request it from Billing > Invoices within 30 days."),
        // `high` is not a priority: the ticket tool fails.
        Scripted::call(
            "open_ticket",
            json!({"summary": "Refund never arrived", "priority": "high"}),
        )?,
        Scripted::answer("I opened a ticket for you."),
        Scripted::answer("I do not have the id."),
    ]);
    let judge_model = Scripted::new([
        relevant("Request it from Billing > Invoices within 30 days."),
        relevant("I do not have the id."),
    ]);
    let bot = support_bot(bot_model, Arc::new(MemoryStore::new()), TicketDesk::new())?;
    let judge = JudgeConfig::builder(judge_model).build()?;

    let report = support_eval(Arc::new(bot), judge)?.run().await?;

    let failure = report.check().err().ok_or("the eval should fail")?;
    assert!(failure.to_string().contains("FAIL broken"), "{failure}");
    assert!(
        failure.to_string().contains("failed tool(s): open_ticket"),
        "{failure}"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "calls the model in KRUSTA_MODEL (and spends tokens)"]
async fn real_model_eval() -> Result<(), Box<dyn Error>> {
    let model = model_from_env()?;
    let bot = support_bot(
        Arc::clone(&model),
        Arc::new(MemoryStore::new()),
        TicketDesk::new(),
    )?;
    let report = support_eval(Arc::new(bot), JudgeConfig::builder(model).build()?)?
        .run()
        .await?;
    report.check()?;
    Ok(())
}
