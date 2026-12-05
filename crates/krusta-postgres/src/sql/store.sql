-- Schema of `PostgresStore`. Idempotent: every statement uses IF NOT EXISTS.
-- Tables are unqualified, so they live in the first schema of the connection's search_path.

CREATE TABLE IF NOT EXISTS krusta_threads (
    id           TEXT PRIMARY KEY,
    resource_id  TEXT NOT NULL,
    title        TEXT,
    metadata     JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at   BIGINT NOT NULL,
    -- Position of the next appended message. Updating it locks the thread row, which
    -- serializes concurrent appends and keeps positions dense and in commit order.
    next_message BIGINT NOT NULL DEFAULT 0
);

-- Serves `list_threads`: per resource, newest first, id as tie-breaker.
CREATE INDEX IF NOT EXISTS krusta_threads_resource_idx
    ON krusta_threads (resource_id, created_at DESC, id);

CREATE TABLE IF NOT EXISTS krusta_messages (
    thread_id TEXT NOT NULL REFERENCES krusta_threads (id) ON DELETE CASCADE,
    position  BIGINT NOT NULL,
    body      JSONB NOT NULL,
    PRIMARY KEY (thread_id, position)
);

CREATE TABLE IF NOT EXISTS krusta_runs (
    id   TEXT PRIMARY KEY,
    body JSONB NOT NULL
);

-- The primary key on (run_id, seq) is what stops two writers from both writing seq N+1.
CREATE TABLE IF NOT EXISTS krusta_checkpoints (
    run_id     TEXT NOT NULL,
    seq        BIGINT NOT NULL CHECK (seq >= 0),
    state      JSONB NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (run_id, seq)
);
