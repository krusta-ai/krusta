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

use std::sync::Arc;

use krusta::daytona::DaytonaProvider;
use krusta::prelude::*;
use krusta_example_common::model_from_env;
use krusta_example_daytona_sandbox::{coder, run_task, workspace};

const SAMPLE: &str = "What is the sum of the prime numbers below 1000?";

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
    let result = run_task(&agent, &workspace, &task).await;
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
