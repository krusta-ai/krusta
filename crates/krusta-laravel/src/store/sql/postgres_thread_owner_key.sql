-- Thread owner keys (RFC 0011) on PostgreSQL: the same migration as `krusta-postgres`
-- (`store_0005_thread_owner_key.sql`), so both stores keep using the same tables.
--
-- Threads are listed per resource, and a resource is keyed by tenant, owner and id (RFC
-- 0011), so two owners of one resource id never see each other's threads. `owner_key` is
-- the owner part of that key, kept next to the owner so `list_threads` filters by owner
-- in the query: the owner's key (`user:<id>`, `service_account:<id>`), an empty string
-- for a thread with no owner, and NULL for an owner without a key (`unknown`, or a value
-- this release cannot read), which no listing returns. An agent gets NULL
-- too, as in `Thread::owner_key`. Stop processes of earlier releases first: a thread
-- they create later has no owner key, and no listing returns it.

ALTER TABLE krusta_threads ADD COLUMN owner_key TEXT;

UPDATE krusta_threads SET owner_key =
    CASE
        WHEN owner IS NULL OR jsonb_typeof(owner) = 'null' THEN ''
        WHEN owner ->> 'type' = 'user' AND jsonb_typeof(owner -> 'user_id') = 'string'
            THEN 'user:' || (owner ->> 'user_id')
        WHEN owner ->> 'type' = 'service_account'
             AND jsonb_typeof(owner -> 'service_account_id') = 'string'
            THEN 'service_account:' || (owner ->> 'service_account_id')
    END;

-- Serves `list_threads`: per tenant, owner and resource, newest first, id as tie-breaker.
DROP INDEX krusta_threads_resource_idx;
CREATE INDEX krusta_threads_resource_idx
    ON krusta_threads (tenant_id, owner_key, resource_id, created_at DESC, id);

-- These tables now match the store schema 5 of `krusta-postgres`, so it must not apply
-- its migrations to them again.
INSERT INTO krusta_schema_versions (component, version) VALUES ('store', 5)
ON CONFLICT (component)
DO UPDATE SET version = GREATEST(krusta_schema_versions.version, EXCLUDED.version);
