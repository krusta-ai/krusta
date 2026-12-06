-- Run claims (RFC 0012): the latest claim of each run, kept after a release so the
-- generation keeps growing. expires_at is in milliseconds since the Unix epoch.
CREATE TABLE krusta_run_claims (
    tenant_id  TEXT NOT NULL,
    run_id     TEXT NOT NULL,
    owner      TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation >= 1),
    expires_at INTEGER NOT NULL,
    takeovers  INTEGER NOT NULL CHECK (takeovers >= 0),
    released   INTEGER NOT NULL CHECK (released IN (0, 1)),
    PRIMARY KEY (tenant_id, run_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
) STRICT;
