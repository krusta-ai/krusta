# Examples

Small, complete programs built only on the public API of the `krusta` crate. Each one is
a workspace crate with a `src/lib.rs` (the agent), a `src/main.rs` (runs it) and tests
that run it against fakes, so CI builds and tests every example.

| Example | Shows |
|---|---|
| [`support-bot`](support-bot) | tools with `#[krusta::tool]` and `TypedTool`, conversation memory per thread, an eval in `cargo test` (`tests/evals.rs`) |
| [`mcp-agent`](mcp-agent) | the tools of an MCP server as agent tools, over streamable HTTP |
| [`daytona-sandbox`](daytona-sandbox) | an agent that writes and runs code in a Daytona sandbox after a person approves it, and cleans it up |

## Choosing the model

Every example reads `KRUSTA_MODEL` ([`common`](common)):

- `echo` (the default) repeats your message. It needs no API key, so the examples run
  anywhere, but it never calls a tool.
- `<provider>/<model>` is a real model, with the provider's key in the environment:

  ```sh
  export KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=...
  cargo run -p krusta-example-support-bot
  ```

  Providers: `anthropic` (`ANTHROPIC_API_KEY`), `openai` (`OPENAI_API_KEY`), `gcp.gemini`
  (`GEMINI_API_KEY`, for example `gcp.gemini/gemini-2.5-pro`) and `ollama` (`OLLAMA_API_BASE_URL`, optional, defaults to `http://localhost:11434`).

The tests use `Scripted` from the same crate, a model that plays back fixed answers, so
they can make the agent call its tools.

```sh
cargo test -p krusta-example-common -p krusta-example-support-bot \
    -p krusta-example-mcp-agent -p krusta-example-daytona-sandbox
```
