//! Runs the support bot against a scripted model: no API key, no network.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use krusta::memory::MemoryStore;
use krusta::prelude::*;
use krusta::serde_json::{Value, json};
use krusta_example_common::Scripted;
use krusta_example_support_bot::{Priority, TicketDesk, support_bot};

/// The outputs of every tool call in `output`, in order.
fn tool_outputs(output: &krusta::agent::AgentOutput) -> Vec<Value> {
    output
        .steps
        .iter()
        .filter_map(|step| step.tool_results.as_ref())
        .flat_map(|message| &message.content)
        .filter_map(|part| match part {
            ContentPart::ToolResult { output, .. } => Some(output.clone()),
            _ => None,
        })
        .collect()
}

fn options(thread: &ThreadId) -> GenerateOptions {
    GenerateOptions::default()
        .with_thread(thread.clone())
        .with_resource(ResourceId::try_from("customer-42").unwrap())
}

#[tokio::test]
async fn answers_from_the_faq() {
    let model = Scripted::new([
        Scripted::call("search_faq", json!({"query": "refund"})).unwrap(),
        Scripted::answer("Request it from Billing > Invoices within 30 days."),
    ]);
    let bot = support_bot(
        model.clone(),
        Arc::new(MemoryStore::new()),
        TicketDesk::new(),
    )
    .unwrap();

    let output = bot
        .generate("How do I get a refund?", options(&ThreadId::generate()))
        .await
        .unwrap();

    assert_eq!(
        output.text,
        "Request it from Billing > Invoices within 30 days."
    );
    let outputs = tool_outputs(&output);
    assert_eq!(outputs.len(), 1);
    assert_eq!(
        outputs[0]["matches"][0]["question"],
        "How do I get a refund?"
    );
    // The model saw both tools and the bot's instructions.
    let request = &model.requests().unwrap()[0];
    let names: Vec<_> = request.tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(names, ["search_faq", "open_ticket"]);
    assert!(
        request
            .system
            .as_deref()
            .unwrap()
            .contains("Search the FAQ")
    );
}

#[tokio::test]
async fn opens_a_ticket_for_the_customer() {
    let model = Scripted::new([
        Scripted::call(
            "open_ticket",
            json!({"summary": "Refund requested last week never arrived", "priority": "urgent"}),
        )
        .unwrap(),
        Scripted::answer("I opened ticket T-1 for you."),
    ]);
    let desk = TicketDesk::new();
    let bot = support_bot(model, Arc::new(MemoryStore::new()), desk.clone()).unwrap();

    let output = bot
        .generate("My refund never arrived!", options(&ThreadId::generate()))
        .await
        .unwrap();

    assert_eq!(tool_outputs(&output), [json!({"ticket_id": "T-1"})]);
    let tickets = desk.tickets().unwrap();
    assert_eq!(tickets.len(), 1);
    assert_eq!(tickets[0].customer, "customer-42");
    assert_eq!(tickets[0].priority, Priority::Urgent);
}

#[tokio::test]
async fn a_bad_ticket_is_reported_to_the_model_not_filed() {
    let model = Scripted::new([
        Scripted::call("open_ticket", json!({"summary": "  ", "priority": "low"})).unwrap(),
        Scripted::answer("Sorry, could you describe the problem?"),
    ]);
    let desk = TicketDesk::new();
    let bot = support_bot(model, Arc::new(MemoryStore::new()), desk.clone()).unwrap();

    let output = bot
        .generate("Help", options(&ThreadId::generate()))
        .await
        .unwrap();

    // A failing tool does not fail the run: the model gets the error and can recover.
    let is_error = output
        .steps
        .iter()
        .filter_map(|step| step.tool_results.as_ref())
        .flat_map(|message| &message.content)
        .any(|part| matches!(part, ContentPart::ToolResult { is_error: true, .. }));
    assert!(is_error);
    assert_eq!(desk.tickets().unwrap(), []);
}

#[tokio::test]
async fn remembers_the_conversation() {
    let model = Scripted::new([
        Scripted::answer("Hi Ana! How can I help?"),
        Scripted::answer("Your name is Ana."),
    ]);
    let bot = support_bot(
        model.clone(),
        Arc::new(MemoryStore::new()),
        TicketDesk::new(),
    )
    .unwrap();
    let thread = ThreadId::generate();

    bot.generate("Hi, I am Ana.", options(&thread))
        .await
        .unwrap();
    bot.generate("What is my name?", options(&thread))
        .await
        .unwrap();

    // The second run sent the first exchange back to the model.
    let second = &model.requests().unwrap()[1];
    let texts: Vec<_> = second.messages.iter().map(Message::text).collect();
    assert_eq!(
        texts,
        [
            "Hi, I am Ana.",
            "Hi Ana! How can I help?",
            "What is my name?"
        ]
    );
}
