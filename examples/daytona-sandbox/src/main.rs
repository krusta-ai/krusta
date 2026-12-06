//! Runs one coding task in a Daytona sandbox and prints the agent's answer.
//!
//! ```sh
//! DAYTONA_API_KEY=... cargo run -p krusta-example-daytona-sandbox      # KRUSTA_MODEL=echo
//! DAYTONA_API_KEY=... KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=... \
//!     cargo run -p krusta-example-daytona-sandbox -- "Sum the primes below 1000"
//! ```
//!
//! Needs `DAYTONA_API_KEY` (and optionally `DAYTONA_API_URL` and `DAYTONA_TARGET`). The
//! arguments, joined, are the task. With `KRUSTA_MODEL=echo` the model never calls a
//! tool, so no sandbox is created.
//!
//! Before the model's code runs, the example prints it and asks `Run it? [y/N]`.
//! Anything but `y` declines the call: the model is told why and can answer without it.

use std::sync::Arc;

use krusta::daytona::DaytonaProvider;
use krusta::prelude::*;
use krusta::tool::{ToolApprovalRequest, ToolApprovalResponse};
use krusta_example_common::model_from_env;
use krusta_example_daytona_sandbox::{Approver, coder, run_task, workspace};

const SAMPLE: &str = "What is the sum of the prime numbers below 1000?";

/// Asks the person at the terminal about each call.
#[derive(Debug)]
struct Terminal;

#[async_trait]
impl Approver for Terminal {
    #[expect(clippy::print_stdout, reason = "an example asks on the terminal")]
    async fn decide(&self, request: &ToolApprovalRequest) -> Result<ToolApprovalResponse> {
        for call in &request.calls {
            let language = call.arguments["language"].as_str().unwrap_or("?");
            let code = call.arguments["code"].as_str().unwrap_or_default();
            println!(
                "approve> {} wants to run this {language} code:\n{code}",
                call.name
            );
        }
        println!("approve> Run it? [y/N]");
        // Reading stdin blocks: keep it off the async runtime's threads.
        let answer = tokio::task::spawn_blocking(|| {
            let mut line = String::new();
            std::io::stdin().read_line(&mut line).map(|_| line)
        })
        .await
        .map_err(|err| Error::internal("the stdin reader panicked").with_source(err))?
        .map_err(|err| {
            // Text that is not UTF-8 is the person's input; any other failure means no
            // one can answer, so the run is cancelled rather than approved.
            let code = if err.kind() == std::io::ErrorKind::InvalidData {
                ErrorCode::InvalidInput
            } else {
                ErrorCode::Cancelled
            };
            Error::new(code, "cannot read the answer from stdin").with_source(err)
        })?;
        Ok(if answer.trim().eq_ignore_ascii_case("y") {
            ToolApprovalResponse::approve_all()
        } else {
            ToolApprovalResponse::decline_all(Some("the user declined to run this code".into()))
        })
    }
}

#[tokio::main]
#[expect(clippy::print_stdout, reason = "an example prints its result")]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let task = if args.is_empty() {
        SAMPLE.to_owned()
    } else {
        args.join(" ")
    };

    let workspace = workspace(Arc::new(DaytonaProvider::from_env()?))?;
    let agent = coder(model_from_env()?, &workspace)?;

    println!("task> {task}");
    let result = run_task(&agent, &workspace, Arc::new(Terminal), &task).await;
    // Destroy any sandbox left behind; the task's error wins.
    let shutdown = workspace.shutdown().await;
    let output = result?;
    shutdown?;

    for step in &output.steps {
        for part in &step.message.content {
            if let ContentPart::ToolCall {
                name, arguments, ..
            } = part
            {
                println!("tool> {name} {arguments}");
            }
        }
    }
    println!("agent> {}", output.text);
    Ok(())
}
