-- Tenants (RFC 0011): `tenant_id` becomes the first column of every key of the store, so
-- the same id in two tenants names two records.
--
-- Existing rows go to the tenant recorded in their owner, or `default`:
-- - An owner of an earlier release (an object without `type`: `{"user_id"?,
--   "tenant_id"?}`) moves its row to its `tenant_id`, and becomes `{"type": "user", ...}`
--   when it has a `user_id`, or no owner when it has none.
-- - A run takes its owner's tenant, else the `tenant_id` in its body; its body gets the
--   same `tenant_id`, so the record and the key agree.
-- - Messages and checkpoints take the tenant of their thread and run (`default` for a
--   checkpoint whose run is gone).
-- - A queued run whose context is of an earlier release (`user_id` and `tenant_id`
--   instead of `caller`) gets a `caller` with that user and tenant.
-- A tenant id that is not valid fails the migration after this script (`migrate` checks
-- every tenant written here), so nothing lands in `default` or out of reach. Ids were
-- unique before, so no new key can collide. Constraints have Postgres's default names
-- (`<table>_pkey`, `<table>_<column>_fkey`), as `store.sql` created them.

ALTER TABLE krusta_threads ADD COLUMN tenant_id TEXT;
UPDATE krusta_threads SET
    tenant_id = CASE WHEN jsonb_typeof(owner) = 'object' AND NOT owner ? 'type'
                     THEN COALESCE(owner ->> 'tenant_id', 'default')
                     ELSE 'default' END,
    owner = CASE WHEN jsonb_typeof(owner) = 'object' AND NOT owner ? 'type'
                 THEN CASE WHEN owner ->> 'user_id' IS NOT NULL
                           THEN jsonb_build_object('type', 'user', 'user_id', owner -> 'user_id')
                           END
                 ELSE owner END;
ALTER TABLE krusta_threads ALTER COLUMN tenant_id SET NOT NULL;

ALTER TABLE krusta_messages ADD COLUMN tenant_id TEXT;
UPDATE krusta_messages AS m SET tenant_id = t.tenant_id
FROM krusta_threads AS t WHERE t.id = m.thread_id;
ALTER TABLE krusta_messages ALTER COLUMN tenant_id SET NOT NULL;

ALTER TABLE krusta_messages DROP CONSTRAINT krusta_messages_thread_id_fkey;
ALTER TABLE krusta_messages DROP CONSTRAINT krusta_messages_pkey;
ALTER TABLE krusta_threads DROP CONSTRAINT krusta_threads_pkey;
ALTER TABLE krusta_threads ADD PRIMARY KEY (tenant_id, id);
ALTER TABLE krusta_messages ADD PRIMARY KEY (tenant_id, thread_id, position);
ALTER TABLE krusta_messages ADD FOREIGN KEY (tenant_id, thread_id)
    REFERENCES krusta_threads (tenant_id, id) ON DELETE CASCADE;

-- Serves `list_threads`: per tenant and resource, newest first, id as tie-breaker.
DROP INDEX krusta_threads_resource_idx;
CREATE INDEX krusta_threads_resource_idx
    ON krusta_threads (tenant_id, resource_id, created_at DESC, id);

ALTER TABLE krusta_runs ADD COLUMN tenant_id TEXT;
UPDATE krusta_runs AS r SET
    tenant_id = m.tenant,
    body = CASE WHEN m.earlier
                THEN (r.body - 'owner') || jsonb_build_object(
                         'tenant_id', m.tenant,
                         'owner', CASE WHEN r.body -> 'owner' ->> 'user_id' IS NOT NULL
                                       THEN jsonb_build_object('type', 'user', 'user_id',
                                                               r.body -> 'owner' -> 'user_id')
                                       END)
                WHEN jsonb_typeof(r.body) = 'object'
                THEN r.body || jsonb_build_object('tenant_id', m.tenant)
                ELSE r.body END
FROM (
    SELECT id, earlier,
        CASE WHEN earlier
             THEN COALESCE(body -> 'owner' ->> 'tenant_id', body ->> 'tenant_id', 'default')
             WHEN jsonb_typeof(body) = 'object'
             THEN COALESCE(body ->> 'tenant_id', 'default')
             ELSE 'default' END AS tenant
    FROM (
        SELECT id, body,
            COALESCE(jsonb_typeof(body) = 'object'
                     AND jsonb_typeof(body -> 'owner') = 'object'
                     AND NOT (body -> 'owner') ? 'type', FALSE) AS earlier
        FROM krusta_runs
    ) AS runs
) AS m
WHERE m.id = r.id;
ALTER TABLE krusta_runs ALTER COLUMN tenant_id SET NOT NULL;
ALTER TABLE krusta_runs DROP CONSTRAINT krusta_runs_pkey;
ALTER TABLE krusta_runs ADD PRIMARY KEY (tenant_id, id);

ALTER TABLE krusta_checkpoints ADD COLUMN tenant_id TEXT;
UPDATE krusta_checkpoints AS c SET tenant_id = COALESCE(
    (SELECT r.tenant_id FROM krusta_runs AS r WHERE r.id = c.run_id), 'default');
ALTER TABLE krusta_checkpoints ALTER COLUMN tenant_id SET NOT NULL;
ALTER TABLE krusta_checkpoints DROP CONSTRAINT krusta_checkpoints_pkey;
ALTER TABLE krusta_checkpoints ADD PRIMARY KEY (tenant_id, run_id, seq);

ALTER TABLE krusta_queued_runs ADD COLUMN tenant_id TEXT;
UPDATE krusta_queued_runs AS q SET
    tenant_id = m.tenant,
    body = CASE WHEN m.earlier
                THEN jsonb_set(q.body, '{context}',
                         ((q.body -> 'context') - 'user_id' - 'tenant_id') || jsonb_build_object(
                             'caller', jsonb_build_object(
                                 'principal',
                                 CASE WHEN q.body -> 'context' ->> 'user_id' IS NOT NULL
                                      THEN jsonb_build_object('type', 'user', 'user_id',
                                                              q.body -> 'context' -> 'user_id')
                                      END,
                                 'scope', jsonb_build_object('tenant_id', m.tenant),
                                 'roles', '[]'::jsonb)))
                ELSE q.body END
FROM (
    SELECT run_id, earlier,
        CASE WHEN earlier
             THEN COALESCE(body -> 'context' ->> 'tenant_id', 'default')
             ELSE COALESCE(body #>> '{context,caller,scope,tenant_id}', 'default') END
            AS tenant
    FROM (
        SELECT run_id, body,
            COALESCE(jsonb_typeof(body -> 'context') = 'object'
                     AND NOT (body -> 'context') ? 'caller'
                     AND ((body -> 'context') ? 'user_id'
                          OR (body -> 'context') ? 'tenant_id'), FALSE) AS earlier
        FROM krusta_queued_runs
    ) AS queued
) AS m
WHERE m.run_id = q.run_id;
ALTER TABLE krusta_queued_runs ALTER COLUMN tenant_id SET NOT NULL;
ALTER TABLE krusta_queued_runs DROP CONSTRAINT krusta_queued_runs_pkey;
ALTER TABLE krusta_queued_runs ADD PRIMARY KEY (tenant_id, run_id);

-- Resources (RFC 0011): keyed by tenant, owner key (empty for no owner) and id. The body
-- is the JSON `Resource`.
CREATE TABLE krusta_resources (
    tenant_id TEXT NOT NULL,
    owner_key TEXT NOT NULL,
    id        TEXT NOT NULL,
    body      JSONB NOT NULL,
    PRIMARY KEY (tenant_id, owner_key, id)
);
