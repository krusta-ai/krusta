-- The run journal (RFC 0012): one record per effect of a run, numbered from 0 without
-- gaps. Times are milliseconds since the Unix epoch. Deleting a run deletes its journal.
CREATE TABLE IF NOT EXISTS krusta_steps (
    tenant_id   TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    seq         BIGINT NOT NULL CHECK (seq >= 0),
    kind        JSONB NOT NULL,
    state       JSONB NOT NULL,
    attempt     BIGINT NOT NULL CHECK (attempt BETWEEN 1 AND 4294967295),
    started_at  BIGINT NOT NULL,
    finished_at BIGINT,
    usage       JSONB,
    PRIMARY KEY (tenant_id, run_id, seq),
    FOREIGN KEY (tenant_id, run_id) REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
);
