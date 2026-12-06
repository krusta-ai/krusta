//! Runs the notes agent against an MCP server and prints its answers.
//!
//! ```sh
//! cargo run -p krusta-example-mcp-agent                         # KRUSTA_MODEL=echo
//! KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=... \
//!     cargo run -p krusta-example-mcp-agent -- "Remember that the demo is on Friday"
//! ```
//!
//! Without `MCP_SERVER_URL` it starts the bundled notes server on `127.0.0.1`. With it,
//! it connects to that server instead (streamable HTTP), sending `MCP_SERVER_TOKEN` as a
//! bearer token when set. Each argument is one message to the agent.

use krusta::prelude::*;
use krusta_example_common::{env_var, model_from_env};
use krusta_example_mcp_agent::{NotesServer, connect, notes_agent, start_notes_server};

const SAMPLE: &[&str] = &[
    "Remember that the demo is on Friday at 10:00.",
    "What do my notes say?",
];

#[tokio::main]
#[expect(clippy::print_stdout, reason = "an example prints its conversation")]
async fn main() -> Result<()> {
    let mut messages: Vec<String> = std::env::args().skip(1).collect();
    if messages.is_empty() {
        messages = SAMPLE.iter().map(|message| (*message).to_owned()).collect();
    }
    // Everything that can fail before the MCP session opens comes first, so that a
    // failure never leaves the session open.
    let model = model_from_env()?;
    let token = env_var("MCP_SERVER_TOKEN")?;

    // Keep the bundled server alive until the end of `main`: dropping it stops it.
    let (url, _bundled) = if let Some(url) = env_var("MCP_SERVER_URL")? {
        (url, None)
    } else {
        let server = start_notes_server(NotesServer::new()).await?;
        (server.url().to_owned(), Some(server))
    };
    let client = connect(&url, token).await?;
    for tool in client.tools() {
        println!("tool: {}", tool.spec().name);
    }

    let result = async {
        let agent = notes_agent(model, client.tools())?;
        for message in messages {
            println!("you> {message}");
            let output = agent
                .generate(message.as_str(), GenerateOptions::default())
                .await?;
            println!("agent> {}", output.text);
        }
        Ok(())
    }
    .await;
    // Close the MCP session even when a run failed; the run's error wins.
    let closed = client.close().await;
    result.and(closed)
}
