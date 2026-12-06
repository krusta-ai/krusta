-- Queued-run records (`QueuedRun`): the validated request and caller context of a stored
-- `pending` run, as an opaque JSON document keyed by run id. No foreign key to
-- `krusta_runs`: records are independent of runs, like checkpoints.
CREATE TABLE IF NOT EXISTS krusta_queued_runs (
    run_id TEXT PRIMARY KEY,
    body   JSONB NOT NULL
);
