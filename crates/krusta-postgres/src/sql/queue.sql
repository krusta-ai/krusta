-- Schema of `PostgresQueue`. Idempotent. All visibility times come from the database
-- clock, so workers with skewed clocks agree on when a job is ready.

CREATE TABLE IF NOT EXISTS krusta_jobs (
    -- Enqueue order: reserve takes the lowest ready `seq` of a queue.
    seq         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id          TEXT NOT NULL UNIQUE,
    queue       TEXT NOT NULL,
    payload     JSONB NOT NULL,
    attempts    INTEGER NOT NULL DEFAULT 0,
    enqueued_at BIGINT NOT NULL,
    -- Not reservable before this time (`run_at`, nack delay or end of the lease).
    visible_at  TIMESTAMPTZ NOT NULL,
    -- Token of the current lease; NULL when the job is not reserved.
    lease_token TEXT
);

CREATE INDEX IF NOT EXISTS krusta_jobs_ready_idx ON krusta_jobs (queue, visible_at, seq);
