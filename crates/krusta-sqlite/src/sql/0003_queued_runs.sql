-- Queued-run records (`QueuedRun`: the validated request and the caller's full context),
-- one JSON document per run id. No foreign key to `krusta_runs`: a server writes the
-- record before the run, and deleting the record never touches the run.
CREATE TABLE krusta_queued_runs (
    run_id TEXT PRIMARY KEY NOT NULL,
    body   TEXT NOT NULL
) STRICT;
