-- Tenants (RFC 0011) on SQLite: the migration of `krusta-sqlite` (`0004_tenant.sql`), with
-- the `next_message` column this store keeps on threads. `tenant_id` becomes the first
-- column of every key, so the same id in two tenants names two records. SQLite cannot
-- change a primary key in place, so each table is rebuilt: create the new table, copy the
-- rows, drop the old one, rename.
--
-- Existing rows go to the tenant recorded in their owner, or `default`:
-- - An owner of an earlier release (an object without `type`: `{"user_id"?,
--   "tenant_id"?}`) moves its row to its `tenant_id`, and becomes `{"type": "user", ...}`
--   when it has a `user_id`, or no owner when it has none.
-- - A run takes its owner's tenant, else the `tenant_id` in its body; its body gets the
--   same `tenant_id`, so the record and the key agree.
-- - Messages and checkpoints take the tenant of their thread and run.
-- - A queued run whose context is of an earlier release (`user_id` and `tenant_id`
--   instead of `caller`) gets a `caller` with that user and tenant.
-- - An earlier owner with only a tenant leaves no owner (`"owner": null` in a run body).
-- Runs in one transaction; `schema::add_tenants` checks every tenant written here before
-- it commits. A value that is not JSON is copied as it is, in `default`, and reading it
-- fails with `backend` as before.

CREATE TABLE krusta_threads_v4 (
    tenant_id    TEXT NOT NULL,
    id           TEXT NOT NULL,
    resource_id  TEXT NOT NULL,
    title        TEXT,
    metadata     TEXT NOT NULL DEFAULT '{}',
    created_at   INTEGER NOT NULL,
    next_message INTEGER NOT NULL DEFAULT 0,
    owner        TEXT,
    PRIMARY KEY (tenant_id, id)
) STRICT;

INSERT INTO krusta_threads_v4
    (tenant_id, id, resource_id, title, metadata, created_at, next_message, owner)
SELECT
    CASE WHEN earlier THEN COALESCE(json_extract(owner, '$.tenant_id'), 'default')
         ELSE 'default' END,
    id, resource_id, title, metadata, created_at, next_message,
    CASE WHEN earlier
         THEN CASE WHEN json_extract(owner, '$.user_id') IS NOT NULL
                   THEN json_object('type', 'user', 'user_id', json_extract(owner, '$.user_id'))
                   END
         ELSE owner END
FROM (
    SELECT *,
        -- `CASE` evaluates `json_type` only for valid JSON, which it needs.
        CASE WHEN json_valid(owner)
             THEN json_type(owner) = 'object' AND json_type(owner, '$.type') IS NULL
             ELSE 0 END
            AS earlier
    FROM krusta_threads
);

CREATE TABLE krusta_messages_v4 (
    tenant_id TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    position  INTEGER NOT NULL,
    body      TEXT NOT NULL,
    PRIMARY KEY (tenant_id, thread_id, position),
    FOREIGN KEY (tenant_id, thread_id)
        REFERENCES krusta_threads_v4 (tenant_id, id) ON DELETE CASCADE
) STRICT;

-- Messages without a thread (left by a connection without foreign keys) could never be
-- read, and are not copied.
INSERT INTO krusta_messages_v4 (tenant_id, thread_id, position, body)
SELECT t.tenant_id, m.thread_id, m.position, m.body
FROM krusta_messages AS m JOIN krusta_threads_v4 AS t ON t.id = m.thread_id;

CREATE TABLE krusta_runs_v4 (
    tenant_id TEXT NOT NULL,
    id        TEXT NOT NULL,
    body      TEXT NOT NULL,
    PRIMARY KEY (tenant_id, id)
) STRICT;

INSERT INTO krusta_runs_v4 (tenant_id, id, body)
SELECT tenant, id,
    CASE WHEN earlier
         THEN json_set(body, '$.tenant_id', CAST(tenant AS TEXT), '$.owner', json(
                  CASE WHEN json_extract(body, '$.owner.user_id') IS NOT NULL
                       THEN json_object('type', 'user',
                                        'user_id', json_extract(body, '$.owner.user_id'))
                       END))
         WHEN json_valid(body) THEN json_set(body, '$.tenant_id', CAST(tenant AS TEXT))
         ELSE body END
FROM (
    SELECT id, body, earlier,
        CASE WHEN earlier
             THEN COALESCE(json_extract(body, '$.owner.tenant_id'),
                           json_extract(body, '$.tenant_id'), 'default')
             WHEN json_valid(body) THEN COALESCE(json_extract(body, '$.tenant_id'), 'default')
             ELSE 'default' END AS tenant
    FROM (
        SELECT id, body,
            CASE WHEN json_valid(body)
                 THEN json_type(body, '$.owner') = 'object'
                      AND json_type(body, '$.owner.type') IS NULL
                 ELSE 0 END AS earlier
        FROM krusta_runs
    )
);

CREATE TABLE krusta_checkpoints_v4 (
    tenant_id  TEXT NOT NULL,
    run_id     TEXT NOT NULL,
    seq        INTEGER NOT NULL CHECK (seq >= 0),
    state      TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, run_id, seq)
) STRICT;

-- Run ids were unique before this migration, so the join finds at most one run.
INSERT INTO krusta_checkpoints_v4 (tenant_id, run_id, seq, state, created_at)
SELECT COALESCE(r.tenant_id, 'default'), c.run_id, c.seq, c.state, c.created_at
FROM krusta_checkpoints AS c LEFT JOIN krusta_runs_v4 AS r ON r.id = c.run_id;

CREATE TABLE krusta_queued_runs_v4 (
    tenant_id TEXT NOT NULL,
    run_id    TEXT NOT NULL,
    body      TEXT NOT NULL,
    PRIMARY KEY (tenant_id, run_id)
) STRICT;

INSERT INTO krusta_queued_runs_v4 (tenant_id, run_id, body)
SELECT tenant, run_id,
    CASE WHEN earlier
         THEN json_set(
                  json_remove(body, '$.context.user_id', '$.context.tenant_id'),
                  '$.context.caller',
                  json_object(
                      'principal', json(
                          CASE WHEN json_extract(body, '$.context.user_id') IS NOT NULL
                               THEN json_object('type', 'user', 'user_id',
                                                json_extract(body, '$.context.user_id'))
                               END),
                      'scope', json_object('tenant_id', CAST(tenant AS TEXT)),
                      'roles', json_array()))
         ELSE body END
FROM (
    SELECT run_id, body, earlier,
        CASE WHEN earlier
             THEN COALESCE(json_extract(body, '$.context.tenant_id'), 'default')
             WHEN json_valid(body)
             THEN COALESCE(json_extract(body, '$.context.caller.scope.tenant_id'), 'default')
             ELSE 'default' END AS tenant
    FROM (
        SELECT run_id, body,
            CASE WHEN json_valid(body)
                 THEN json_type(body, '$.context.caller') IS NULL
                      AND (json_type(body, '$.context.user_id') IS NOT NULL
                           OR json_type(body, '$.context.tenant_id') IS NOT NULL)
                 ELSE 0 END AS earlier
        FROM krusta_queued_runs
    )
);

DROP TABLE krusta_messages;
DROP TABLE krusta_threads;
DROP TABLE krusta_runs;
DROP TABLE krusta_checkpoints;
DROP TABLE krusta_queued_runs;

-- Renaming a table also renames it in the foreign keys that point at it.
ALTER TABLE krusta_threads_v4 RENAME TO krusta_threads;
ALTER TABLE krusta_messages_v4 RENAME TO krusta_messages;
ALTER TABLE krusta_runs_v4 RENAME TO krusta_runs;
ALTER TABLE krusta_checkpoints_v4 RENAME TO krusta_checkpoints;
ALTER TABLE krusta_queued_runs_v4 RENAME TO krusta_queued_runs;

-- Serves `list_threads`: per tenant and resource, newest first, id as tie-breaker.
CREATE INDEX krusta_threads_resource_idx
    ON krusta_threads (tenant_id, resource_id, created_at DESC, id);

-- Resources (RFC 0011): keyed by tenant, owner key (empty for no owner) and id. The body
-- is the JSON `Resource`.
CREATE TABLE IF NOT EXISTS krusta_resources (
    tenant_id TEXT NOT NULL,
    owner_key TEXT NOT NULL,
    id        TEXT NOT NULL,
    body      TEXT NOT NULL,
    PRIMARY KEY (tenant_id, owner_key, id)
) STRICT;
