-- Thread owner keys (RFC 0011) on SQLite: the same migration as `krusta-sqlite`
-- (`0006_thread_owner_key.sql`).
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
        WHEN owner IS NULL THEN ''
        WHEN NOT json_valid(owner) THEN NULL
        WHEN json_type(owner) = 'null' THEN ''
        WHEN json_extract(owner, '$.type') = 'user'
             AND json_type(owner, '$.user_id') = 'text'
            THEN 'user:' || json_extract(owner, '$.user_id')
        WHEN json_extract(owner, '$.type') = 'service_account'
             AND json_type(owner, '$.service_account_id') = 'text'
            THEN 'service_account:' || json_extract(owner, '$.service_account_id')
    END;

-- Serves `list_threads`: per tenant, owner and resource, newest first, id as tie-breaker.
DROP INDEX krusta_threads_resource_idx;
CREATE INDEX krusta_threads_resource_idx
    ON krusta_threads (tenant_id, owner_key, resource_id, created_at DESC, id);
