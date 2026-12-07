-- Run claims and named leases (RFC 0012): the tables of `krusta-postgres` store schema 5,
-- so an app can switch between the two stores on one database.

-- The latest claim of each run, kept after a release so the generation keeps growing.
-- expires_at is in milliseconds since the Unix epoch, by the database clock.
CREATE TABLE IF NOT EXISTS krusta_run_claims (
    tenant_id  TEXT NOT NULL,
    run_id     TEXT NOT NULL,
    owner      TEXT NOT NULL,
    generation BIGINT NOT NULL CHECK (generation >= 1),
    expires_at BIGINT NOT NULL,
    takeovers  BIGINT NOT NULL CHECK (takeovers >= 0),
    released   BOOLEAN NOT NULL,
    PRIMARY KEY (tenant_id, run_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
);

-- Recovery lists claims that were not released, oldest expiry first.
CREATE INDEX IF NOT EXISTS krusta_run_claims_lapsed ON krusta_run_claims (expires_at)
    WHERE NOT released;

-- Named leases, such as the leadership of the recovery loop. A released lease is deleted.
CREATE TABLE IF NOT EXISTS krusta_leases (
    name       TEXT NOT NULL PRIMARY KEY,
    owner      TEXT NOT NULL,
    expires_at BIGINT NOT NULL
);

-- These tables now match `krusta-postgres` store schema 5, so it must not apply that
-- migration again.
CREATE TABLE IF NOT EXISTS krusta_schema_versions (
    component TEXT PRIMARY KEY,
    version   BIGINT NOT NULL CHECK (version >= 0)
);
INSERT INTO krusta_schema_versions (component, version) VALUES ('store', 5)
ON CONFLICT (component)
DO UPDATE SET version = GREATEST(krusta_schema_versions.version, EXCLUDED.version);
