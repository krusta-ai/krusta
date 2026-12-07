//! Runs the support bot on a short conversation and prints its answers.
//!
//! ```sh
//! cargo run -p krusta-example-support-bot                       # KRUSTA_MODEL=echo
//! KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=... \
//!     cargo run -p krusta-example-support-bot -- "My export link never arrived"
//! ```
//!
//! Each argument is one customer message, sent in order on the same thread. Without
//! arguments the bot gets a sample conversation.

use std::sync::Arc;

use krusta::memory::MemoryStore;
use krusta::prelude::*;
use krusta_example_common::model_from_env;
use krusta_example_support_bot::{TicketDesk, support_bot};

const SAMPLE: &[&str] = &[
    "How do I get a refund?",
    "I asked for one last week and nothing happened. Please open a ticket.",
];

#[tokio::main]
#[expect(clippy::print_stdout, reason = "an example prints its conversation")]
async fn main() -> Result<()> {
    let mut messages: Vec<String> = std::env::args().skip(1).collect();
    if messages.is_empty() {
        messages = SAMPLE.iter().map(|message| (*message).to_owned()).collect();
    }

    let desk = TicketDesk::new();
    let bot = support_bot(
        model_from_env()?,
        Arc::new(MemoryStore::new()),
        desk.clone(),
    )?;

    // One thread per conversation and one resource per customer: the memory recalls the
    // thread's earlier messages on every run.
    let thread = ThreadId::generate();
    let customer = ResourceId::try_from("customer-42")?;
    for message in messages {
        println!("customer> {message}");
        let options = GenerateOptions::default()
            .with_thread(thread.clone())
            .with_resource(customer.clone());
        let output = bot.generate(message.as_str(), options).await?;
        println!("bot> {}", output.text);
    }
    for ticket in desk.tickets()? {
        let customer = ticket
            .customer
            .as_ref()
            .map_or("anonymous", ResourceId::as_str);
        println!(
            "ticket {} for {customer} ({:?}): {}",
            ticket.id, ticket.priority, ticket.summary
        );
    }
    Ok(())
}
