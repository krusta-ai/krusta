-- Thread owner keys (RFC 0011) on PostgreSQL: the same migration as `krusta-postgres`
-- (`store_0006_thread_owner_key.sql`), so both stores keep using the same tables.
--
-- Threads are listed per resource, and a resource is keyed by tenant, owner and id (RFC
-- 0011), so two owners of one resource id never see each other's threads. `owner_key` is
-- the owner part of that key, kept next to the owner so `list_threads` filters by owner
-- in the query: the owner's key (`user:<id>`, `service_account:<id>`), an empty string
-- for a thread with no owner, and NULL for an owner without a key (`unknown`, or a value
-- this release cannot read), which no listing returns. An agent gets NULL
-- too, as in `Thread::owner_key`. Stop processes of earlier releases first: a thread
-- they create later has no owner key, and no listing returns it.

-- `krusta-laravel` may have added the column already on shared tables (see its migration),
-- so every step can run again: the key is computed the same way each time.
ALTER TABLE krusta_threads ADD COLUMN IF NOT EXISTS owner_key TEXT;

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
DROP INDEX IF EXISTS krusta_threads_resource_idx;
CREATE INDEX krusta_threads_resource_idx
    ON krusta_threads (tenant_id, owner_key, resource_id, created_at DESC, id);

-- `krusta-postgres` records the schema it applied in `krusta_schema_versions`. Its store
-- version 6 is this migration, after version 5 (run claims, which this package does not
-- create). Record 6 only over a 5: from 4, `krusta-postgres` still applies 5 and then this
-- migration again, which changes nothing.
UPDATE krusta_schema_versions SET version = 6 WHERE component = 'store' AND version = 5;
