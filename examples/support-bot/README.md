# Support bot

A customer support agent that answers from a FAQ, opens tickets when the FAQ does not
help, and remembers each conversation.

```sh
cargo run -p krusta-example-support-bot
KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=... \
    cargo run -p krusta-example-support-bot -- "How do I get a refund?" "Open a ticket, please"
```

Each argument is one customer message, sent in order on the same thread.

## What it shows

- **A stateless tool with `#[krusta::tool]`**: `search_faq` is an `async fn`; the macro
  makes it a `TypedTool` whose input schema comes from `SearchFaqInput`.
- **A tool with state**: `OpenTicket` implements `TypedTool` by hand and holds a
  `TicketDesk`. It reads the customer from the run's resource (`ToolContext::resource_id`).
- **Tool errors go back to the model**: an empty ticket summary fails the tool call, not
  the run; the model gets the error and can ask the customer.
- **Memory**: `Memory::new(store).last_messages(20)` recalls the thread's earlier
  messages on every run. The example keeps them in `krusta::memory::MemoryStore`; swap it
  for the Postgres, Redis or SQLite store to keep them across restarts.

- **An eval in `cargo test`** (`tests/evals.rs`, krusta feature `evals`): the bot runs on
  two cases, one of them two turns long. Gates check that no tool failed and that the bot
  made at most two tool calls; a threshold asks an LLM judge whether the answers are
  relevant. Scripted models play the bot and the judge, so it runs in CI with no key. To
  run it against a real model:

  ```sh
  KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=... \
      cargo test -p krusta-example-support-bot --test evals -- --ignored
  ```

Tests: `tests/support_bot.rs` and `tests/evals.rs`.
