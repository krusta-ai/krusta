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
//! No answer within 5 minutes declines it too, so the sandbox does not wait forever.

use std::sync::Arc;

use krusta::daytona::DaytonaProvider;
use krusta::prelude::*;
use krusta::tool::{ToolApprovalRequest, ToolApprovalResponse};
use krusta_example_common::model_from_env;
use krusta_example_daytona_sandbox::{
    ANSWER_TIME_LIMIT, Approver, coder, decide_from_answer, run_task, workspace,
};
use tokio::sync::{Mutex, mpsc};

const SAMPLE: &str = "What is the sum of the prime numbers below 1000?";

/// Asks the person at the terminal about each call, and declines the calls when no answer
/// comes within [`ANSWER_TIME_LIMIT`].
#[derive(Debug)]
struct Terminal {
    /// Lines read from stdin by a thread of their own; see [`Terminal::new`].
    lines: Mutex<mpsc::UnboundedReceiver<std::io::Result<String>>>,
}

impl Terminal {
    /// Reads stdin on a plain thread, not `spawn_blocking`: a read still waiting after the
    /// time limit would keep the runtime, and so the program, from exiting.
    fn new() -> Self {
        let (sender, lines) = mpsc::unbounded_channel();
        std::thread::spawn(move || {
            loop {
                let mut line = String::new();
                let read = std::io::stdin().read_line(&mut line);
                // Stop at end of input, on an error, or once nobody listens.
                let last = !matches!(read, Ok(n) if n > 0);
                if sender.send(read.map(|_| line)).is_err() || last {
                    return;
                }
            }
        });
        Self {
            lines: Mutex::new(lines),
        }
    }
}

#[async_trait]
impl Approver for Terminal {
    #[expect(clippy::print_stdout, reason = "an example asks on the terminal")]
    async fn decide(&self, request: &ToolApprovalRequest) -> Result<ToolApprovalResponse> {
        let mut lines = self.lines.lock().await;
        // A line typed after an earlier prompt timed out does not answer this one.
        while matches!(lines.try_recv(), Ok(Ok(_))) {}
        for call in &request.calls {
            let language = call.arguments["language"].as_str().unwrap_or("?");
            let code = call.arguments["code"].as_str().unwrap_or_default();
            println!(
                "approve> {} wants to run this {language} code:\n{code}",
                call.name
            );
        }
        println!(
            "approve> Run it? [y/N] (declined after {} minutes without an answer)",
            ANSWER_TIME_LIMIT.as_secs() / 60
        );
        let answer = async {
            match lines.recv().await {
                // End of input: no one is there to approve.
                None => Ok(String::new()),
                Some(read) => read.map_err(|err| {
                    // Text that is not UTF-8 is the person's input; any other failure means
                    // no one can answer, so the run is cancelled rather than approved.
                    let code = if err.kind() == std::io::ErrorKind::InvalidData {
                        ErrorCode::InvalidInput
                    } else {
                        ErrorCode::Cancelled
                    };
                    Error::new(code, "cannot read the answer from stdin").with_source(err)
                }),
            }
        };
        decide_from_answer(answer, ANSWER_TIME_LIMIT).await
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
    let result = run_task(&agent, &workspace, Arc::new(Terminal::new()), &task).await;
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
