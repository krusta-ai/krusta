-- The run journal (RFC 0012): the table of `krusta-postgres` store schema 7, so an app can
-- switch between the two stores on one database.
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

-- The store's tables now match `krusta-postgres` store schema 7, so it must not apply
-- that migration again.
CREATE TABLE IF NOT EXISTS krusta_schema_versions (
    component TEXT PRIMARY KEY,
    version   BIGINT NOT NULL CHECK (version >= 0)
);
INSERT INTO krusta_schema_versions (component, version) VALUES ('store', 7)
ON CONFLICT (component)
DO UPDATE SET version = GREATEST(krusta_schema_versions.version, EXCLUDED.version);
