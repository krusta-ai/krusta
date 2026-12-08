//! Compile-time checks: the client handles are `Send + Sync` and the futures of their main
//! `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_client::{Client, ExperimentStream, RunStream};
use krusta_core::api::CreateRunRequest;
use krusta_core::experiment::CreateExperimentRequest;
use krusta_core::id::{AgentId, ExperimentId, RunId};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Client>();
    assert_send_sync::<RunStream>();
    assert_send_sync::<ExperimentStream>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn client_futures_are_send(client: &Client, agent: &AgentId, run: &RunId, req: &CreateRunRequest) {
    assert_send(&client.create_run(agent, req));
    assert_send(&client.stream_run(agent, req));
    assert_send(&client.get_run(run));
}

#[expect(dead_code, reason = "compile-time check only")]
fn experiment_futures_are_send(
    client: &Client,
    experiment: &ExperimentId,
    req: &CreateExperimentRequest,
) {
    assert_send(&client.start_experiment(req));
    assert_send(&client.stream_experiment_events(experiment, None));
}
