-- The run journal (RFC 0012): one record per effect of a run, numbered from 0 without
-- gaps. kind, state and usage are JSON; times are milliseconds since the Unix epoch.
-- Deleting a run deletes its journal.
CREATE TABLE krusta_steps (
    tenant_id   TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    seq         INTEGER NOT NULL CHECK (seq >= 0),
    kind        TEXT NOT NULL,
    state       TEXT NOT NULL,
    attempt     INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 4294967295),
    started_at  INTEGER NOT NULL,
    finished_at INTEGER,
    usage       TEXT,
    PRIMARY KEY (tenant_id, run_id, seq),
    FOREIGN KEY (tenant_id, run_id) REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
) STRICT;
