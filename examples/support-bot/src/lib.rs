//! A customer support bot built with Krusta.
//!
//! The bot answers from a small FAQ ([`SearchFaq`]), opens a ticket when the FAQ does not
//! help ([`OpenTicket`], which files it in a [`TicketDesk`]), and remembers each
//! conversation: runs on the same thread recall the earlier messages through
//! [`Memory`].
//!
//! [`support_bot`] wires it together; `src/main.rs` runs it with the model in
//! `KRUSTA_MODEL`, and `tests/support_bot.rs` runs it against a scripted model.

use std::cmp::Reverse;
use std::sync::{Arc, Mutex, PoisonError};

use krusta::connector::ThreadStore;
use krusta::history::Memory;
use krusta::prelude::*;
use krusta::schemars::JsonSchema;
use krusta::serde::{Deserialize, Serialize};

/// The bot's agent id.
pub const AGENT_ID: &str = "support-bot";

/// What the bot is told before every conversation.
pub const INSTRUCTIONS: &str = "You are the support assistant of Acme Cloud. \
Search the FAQ before you answer a question about the product. \
If the FAQ does not answer it, or the customer reports a problem you cannot solve, \
open a ticket and give the customer its id. Answer briefly, in the customer's language.";

/// The bot: a model with [`INSTRUCTIONS`], [`SearchFaq`], [`OpenTicket`] and a memory of
/// the last 20 messages of each thread, kept in `store`.
///
/// Fails with `invalid_input` when the agent's settings are invalid (they are not, here).
pub fn support_bot(
    model: Arc<dyn ModelProvider>,
    store: Arc<dyn ThreadStore>,
    desk: TicketDesk,
) -> Result<Agent> {
    Agent::builder(AGENT_ID)
        .description("Answers customer questions and opens support tickets.")
        .model_arc(model)
        .instructions(INSTRUCTIONS)
        .tool(SearchFaq)
        .tool(OpenTicket::new(desk))
        .memory(Memory::new(store).last_messages(20))
        .build()
}

/// One FAQ entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(crate = "krusta::serde")]
#[schemars(crate = "krusta::schemars")]
pub struct FaqEntry {
    /// The question, as customers ask it.
    pub question: &'static str,
    /// The answer.
    pub answer: &'static str,
}

/// The FAQ the bot searches. A real bot would search a knowledge base or a vector store.
pub const FAQ: &[FaqEntry] = &[
    FaqEntry {
        question: "How do I get a refund?",
        answer: "Refunds are available within 30 days of purchase from Billing > Invoices > Request refund.",
    },
    FaqEntry {
        question: "How do I reset my password?",
        answer: "Use 'Forgot password' on the sign-in page; the reset link expires after one hour.",
    },
    FaqEntry {
        question: "Which plans include priority support?",
        answer: "The Team and Enterprise plans include priority support with a 4-hour response time.",
    },
    FaqEntry {
        question: "How do I export my data?",
        answer: "Settings > Data > Export creates a ZIP archive and emails you a download link.",
    },
];

/// Input of [`SearchFaq`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(crate = "krusta::serde")]
#[schemars(crate = "krusta::schemars")]
pub struct SearchFaqInput {
    /// Keywords from the customer's question, for example "refund invoice".
    pub query: String,
}

/// Output of [`SearchFaq`].
#[derive(Debug, Serialize, JsonSchema)]
#[serde(crate = "krusta::serde")]
#[schemars(crate = "krusta::schemars")]
pub struct SearchFaqOutput {
    /// The entries that share a keyword with the query, best match first. Empty when
    /// nothing matches.
    pub matches: Vec<FaqEntry>,
}

/// Searches the FAQ for entries that share keywords with `query`.
#[krusta::tool]
pub async fn search_faq(_ctx: &ToolContext, input: SearchFaqInput) -> Result<SearchFaqOutput> {
    let keywords = words(&input.query);
    if keywords.is_empty() {
        return Err(Error::invalid_input("query has no keywords"));
    }
    let mut scored: Vec<(usize, &FaqEntry)> = FAQ
        .iter()
        .map(|entry| {
            let text = words(&format!("{} {}", entry.question, entry.answer));
            let score = keywords.iter().filter(|word| text.contains(word)).count();
            (score, entry)
        })
        .filter(|(score, _)| *score > 0)
        .collect();
    // Best score first. The sort is stable: entries with the same score keep the FAQ's order.
    scored.sort_by_key(|(score, _)| Reverse(*score));
    Ok(SearchFaqOutput {
        matches: scored.into_iter().map(|(_, entry)| entry.clone()).collect(),
    })
}

/// The lowercase words of `text` that are long enough to mean something.
fn words(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|word| word.chars().count() >= 3)
        .map(str::to_lowercase)
        .collect()
}

/// How urgent a ticket is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(crate = "krusta::serde", rename_all = "snake_case")]
#[schemars(crate = "krusta::schemars")]
pub enum Priority {
    /// A question or a small annoyance.
    Low,
    /// Something does not work, but there is a workaround.
    Normal,
    /// The customer cannot work.
    Urgent,
}

/// A support ticket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ticket {
    /// The ticket id, for example `T-1`.
    pub id: String,
    /// The customer: the resource of the run, or `anonymous` without one.
    pub customer: String,
    /// What the customer needs, in one sentence.
    pub summary: String,
    /// How urgent it is.
    pub priority: Priority,
}

/// Where [`OpenTicket`] files tickets. Clones share the same tickets.
///
/// Kept in memory for the example; a real bot would call a help desk's API.
#[derive(Debug, Clone, Default)]
pub struct TicketDesk {
    tickets: Arc<Mutex<Vec<Ticket>>>,
}

impl TicketDesk {
    /// An empty desk.
    pub fn new() -> Self {
        Self::default()
    }

    /// Files a ticket and returns it, with the next id.
    ///
    /// Fails with `internal` when a thread panicked while filing a ticket.
    pub fn open(&self, customer: String, summary: String, priority: Priority) -> Result<Ticket> {
        let mut tickets = self.tickets.lock().map_err(poisoned)?;
        let ticket = Ticket {
            id: format!("T-{}", tickets.len() + 1),
            customer,
            summary,
            priority,
        };
        tickets.push(ticket.clone());
        Ok(ticket)
    }

    /// Every ticket filed so far, oldest first.
    ///
    /// Fails with `internal` when a thread panicked while filing a ticket.
    pub fn tickets(&self) -> Result<Vec<Ticket>> {
        Ok(self.tickets.lock().map_err(poisoned)?.clone())
    }
}

fn poisoned<T>(_: PoisonError<T>) -> Error {
    Error::internal("the ticket desk's lock is poisoned")
}

/// Input of [`OpenTicket`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(crate = "krusta::serde")]
#[schemars(crate = "krusta::schemars")]
pub struct OpenTicketInput {
    /// What the customer needs, in one sentence.
    pub summary: String,
    /// How urgent it is.
    pub priority: Priority,
}

/// Output of [`OpenTicket`].
#[derive(Debug, Serialize, JsonSchema)]
#[serde(crate = "krusta::serde")]
#[schemars(crate = "krusta::schemars")]
pub struct OpenTicketOutput {
    /// The new ticket's id, to give to the customer.
    pub ticket_id: String,
}

/// Opens a support ticket in a [`TicketDesk`] for the run's customer (its resource).
///
/// A tool with state is a struct that implements [`TypedTool`] by hand; a stateless one
/// can use `#[krusta::tool]`, like [`search_faq`].
#[derive(Debug, Clone)]
pub struct OpenTicket {
    desk: TicketDesk,
}

impl OpenTicket {
    /// A tool that files tickets in `desk`.
    pub fn new(desk: TicketDesk) -> Self {
        Self { desk }
    }
}

#[async_trait]
impl TypedTool for OpenTicket {
    type Input = OpenTicketInput;
    type Output = OpenTicketOutput;
    const NAME: ToolName = ToolName::from_static("open_ticket");
    const DESCRIPTION: &'static str =
        "Opens a support ticket when the FAQ does not solve the customer's problem.";

    async fn run(&self, ctx: &ToolContext, input: OpenTicketInput) -> Result<OpenTicketOutput> {
        let summary = input.summary.trim();
        if summary.is_empty() {
            return Err(Error::invalid_input("summary is empty"));
        }
        let customer = ctx
            .resource_id
            .as_ref()
            .map_or("anonymous", ResourceId::as_str);
        let ticket = self
            .desk
            .open(customer.to_owned(), summary.to_owned(), input.priority)?;
        Ok(OpenTicketOutput {
            ticket_id: ticket.id,
        })
    }
}
