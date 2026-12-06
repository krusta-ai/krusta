-- Schema version 1 of `SqliteStore`. Applied once, in a transaction, by `SqliteStore::open`
-- and `SqliteStore::in_memory`, which then set `PRAGMA user_version = 1`.
-- JSON values are stored as TEXT; timestamps as integer milliseconds.

CREATE TABLE krusta_threads (
    id          TEXT PRIMARY KEY NOT NULL,
    resource_id TEXT NOT NULL,
    title       TEXT,
    metadata    TEXT NOT NULL DEFAULT '{}',
    created_at  INTEGER NOT NULL
) STRICT;

-- Serves `list_threads`: per resource, newest first, id as tie-breaker.
CREATE INDEX krusta_threads_resource_idx
    ON krusta_threads (resource_id, created_at DESC, id);

CREATE TABLE krusta_messages (
    thread_id TEXT NOT NULL REFERENCES krusta_threads (id) ON DELETE CASCADE,
    position  INTEGER NOT NULL,
    body      TEXT NOT NULL,
    PRIMARY KEY (thread_id, position)
) STRICT;

CREATE TABLE krusta_runs (
    id   TEXT PRIMARY KEY NOT NULL,
    body TEXT NOT NULL
) STRICT;

-- The primary key on (run_id, seq) is what stops two writers from both writing seq N+1.
CREATE TABLE krusta_checkpoints (
    run_id     TEXT NOT NULL,
    seq        INTEGER NOT NULL CHECK (seq >= 0),
    state      TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, seq)
) STRICT;
