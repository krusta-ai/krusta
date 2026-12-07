-- Checkpoint journal fields (RFC 0012): the columns of `krusta-postgres` store schema 6,
-- so an app can switch between the two stores on one database.
ALTER TABLE krusta_checkpoints
    ADD COLUMN IF NOT EXISTS journal_seq BIGINT CHECK (journal_seq >= 0),
    ADD COLUMN IF NOT EXISTS state_version BIGINT NOT NULL DEFAULT 0
        CHECK (state_version BETWEEN 0 AND 4294967295);

-- These columns now match `krusta-postgres` store schema 6, so it must not apply that
-- migration again.
CREATE TABLE IF NOT EXISTS krusta_schema_versions (
    component TEXT PRIMARY KEY,
    version   BIGINT NOT NULL CHECK (version >= 0)
);
INSERT INTO krusta_schema_versions (component, version) VALUES ('store', 6)
ON CONFLICT (component)
DO UPDATE SET version = GREATEST(krusta_schema_versions.version, EXCLUDED.version);
