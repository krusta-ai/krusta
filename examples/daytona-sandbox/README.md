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

## What it shows

- **`Workspace`**: `Workspace::builder(provider).lifecycle(Lifecycle::PerRun)` gives the
  agent `execute_code`, `read_file`, `write_file`, `list_dir` and `search`. The sandbox is
  created on the first tool call of a run.
- **Any provider**: the agent only sees `Arc<dyn SandboxProvider>`. `main.rs` passes
  `DaytonaProvider::from_env()`; the tests pass a local stand-in.
- **Cleanup**: `run_task` destroys the run's sandbox even when the run fails, and `main`
  calls `workspace.shutdown()` before it exits. Sandboxes cost money until destroyed.
- **Confinement**: the file tools refuse paths outside the workspace root, such as
  `../../etc/passwd`.

Tests: `tests/daytona_sandbox.rs`. The local stand-in runs real processes in a temporary
directory and isolates nothing: it is only for tests whose code is written in the test.
