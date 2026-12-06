-- Run claims (RFC 0012): the latest claim of each run, kept after a release so the
-- generation keeps growing. expires_at is in milliseconds since the Unix epoch, by the
-- database clock.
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
