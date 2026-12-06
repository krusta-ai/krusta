# Daytona sandbox

An agent that solves tasks by writing and running code in a [Daytona](https://www.daytona.io)
sandbox, so the code the model writes never runs on your machine.

```sh
export DAYTONA_API_KEY=...
KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=... \
    cargo run -p krusta-example-daytona-sandbox -- "Sum the primes below 1000"
```

Needs `DAYTONA_API_KEY`; `DAYTONA_API_URL` and `DAYTONA_TARGET` are optional. With
`KRUSTA_MODEL=echo` the model never calls a tool, so no sandbox is created.

Before the model's code runs, the example prints it and asks `Run it? [y/N]`. Anything but
`y` declines the call: the code does not run, and the model is told why. No answer within
5 minutes (`ANSWER_TIME_LIMIT`) declines it too: the run's sandbox stays alive, and costs
money, while the prompt waits.

## What it shows

- **`Workspace`**: `Workspace::builder(provider).lifecycle(Lifecycle::PerRun)` gives the
  agent `execute_code`, `read_file`, `write_file`, `list_dir` and `search`. The sandbox is
  created on the first tool call of a run.
- **Tool approval**: `.require_approval("execute_code")` suspends the run before any
  code runs (`StopReason::Suspended`, with the calls in `output.approval`). `run_task`
  hands them to an `Approver` (a person at the terminal in `main.rs`, a fixed answer in
  the tests) and continues with `agent.resume(&run_id, response)` until the run ends.
  A declined call reaches the model as an error result (code `cancelled`) with the
  reason. The file tools need no approval. Model calls before and after each resume
  count toward the agent's `max_steps`, so a model that keeps asking cannot loop forever.
- **Any provider**: the agent only sees `Arc<dyn SandboxProvider>`. `main.rs` passes
  `DaytonaProvider::from_env()`; the tests pass a local stand-in.
- **Cleanup**: `run_task` destroys the run's sandbox even when the run fails or its
  future is dropped (the run and the cleanup happen in a spawned task), and `main` calls
  `workspace.shutdown()` before it exits. Sandboxes cost money until destroyed; if the
  process dies mid-run, Daytona's own expiry is the backstop (by default it stops a
  sandbox after 15 idle minutes and then deletes it).
- **Confinement**: the file tools refuse paths outside the workspace root, such as
  `../../etc/passwd`.

Tests: `tests/daytona_sandbox.rs`. The local stand-in runs real processes in a temporary
directory and isolates nothing: it is only for tests whose code is written in the test.
