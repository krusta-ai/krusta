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

-- Recovery lists claims that were not released, oldest expiry first.
CREATE INDEX krusta_run_claims_lapsed ON krusta_run_claims (expires_at) WHERE released = 0;

-- Named leases (RFC 0012), such as the leadership of the recovery loop. A released lease
-- is deleted.
CREATE TABLE krusta_leases (
    name       TEXT NOT NULL PRIMARY KEY,
    owner      TEXT NOT NULL,
    expires_at INTEGER NOT NULL
) STRICT;
