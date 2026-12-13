//! Compile-time checks: the client handles are `Send + Sync` and the futures of their main
//! `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to compile.

use krusta_client::{Client, ExperimentStream, RunStream, SnapshotStream};
use krusta_core::api::CreateRunRequest;
use krusta_core::experiment::CreateExperimentRequest;
use krusta_core::feedback::{AddEntriesRequest, CreateQueueRequest, ReviewRequest, ScoreUpdate};
use krusta_core::id::{AgentId, AnnotationQueueId, ExperimentId, RunId, ScoreId};
use krusta_core::page::PageRequest;
use krusta_core::trace::TraceId;

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Client>();
    assert_send_sync::<RunStream>();
    assert_send_sync::<ExperimentStream>();
    assert_send_sync::<SnapshotStream>();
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

#[expect(dead_code, reason = "compile-time check only")]
fn queue_futures_are_send(
    client: &Client,
    queue: &AnnotationQueueId,
    trace: &TraceId,
    create: &CreateQueueRequest,
    entries: &AddEntriesRequest,
    review: &ReviewRequest,
) {
    let page = PageRequest::default();
    assert_send(&client.list_queues(&page));
    assert_send(&client.create_queue(create));
    assert_send(&client.get_queue(queue));
    assert_send(&client.delete_queue(queue));
    assert_send(&client.list_queue_entries(queue, None, &page));
    assert_send(&client.add_queue_entries(queue, entries));
    assert_send(&client.assign_queue_entry(queue, trace, None));
    assert_send(&client.review_queue_entry(queue, trace, review));
}

#[expect(dead_code, reason = "compile-time check only")]
fn score_futures_are_send(client: &Client, score: &ScoreId, update: &ScoreUpdate) {
    assert_send(&client.update_score(score, update));
    assert_send(&client.list_scorers());
}

#[expect(dead_code, reason = "compile-time check only")]
fn snapshot_futures_are_send(client: &Client, dataset: &krusta_core::id::DatasetId) {
    assert_send(&client.export_dataset_snapshot(dataset, None));
    assert_send(&client.import_dataset_snapshot(dataset, Vec::new()));
}
