-- Experiments (RFC 0017), experiment version 1. Ids use the "C" collation, so they sort
-- byte by byte on every server. `record` is the whole `Experiment` as `json`;
-- `dataset_id`, `created_at` and `status` are copies for lists and recovery, kept in step
-- with it. `lease_owner` and `lease_expires_at` hold the experiment's lease (both NULL
-- without one), by the server's clock, and `last_seq` the last `seq` given to one of its
-- item results.
CREATE TABLE IF NOT EXISTS krusta_experiments (
    tenant_id        TEXT COLLATE "C" NOT NULL,
    id               TEXT COLLATE "C" NOT NULL,
    dataset_id       TEXT COLLATE "C" NOT NULL,
    created_at       BIGINT NOT NULL,
    status           TEXT COLLATE "C" NOT NULL,
    lease_owner      TEXT COLLATE "C",
    lease_expires_at BIGINT,
    last_seq         BIGINT NOT NULL DEFAULT 0 CHECK (last_seq >= 0),
    record           JSON NOT NULL,
    PRIMARY KEY (tenant_id, id),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL))
);

-- `list_experiments`: newest first, then by id, optionally of one dataset.
CREATE INDEX IF NOT EXISTS krusta_experiments_created
    ON krusta_experiments (tenant_id, created_at DESC, id);
CREATE INDEX IF NOT EXISTS krusta_experiments_dataset
    ON krusta_experiments (tenant_id, dataset_id, created_at DESC, id);
-- `list_lapsed_experiments` spans tenants: non-terminal experiments, by when their lapse
-- started (lease expiry, else creation), then tenant and id.
CREATE INDEX IF NOT EXISTS krusta_experiments_lapse
    ON krusta_experiments ((COALESCE(lease_expires_at, created_at)), tenant_id, id)
    WHERE status IN ('pending', 'running');

-- One result per item of an experiment. `record` is the `ItemResult` as `json` without
-- its `output`, which `output` holds apart (NULL without one) so comparisons never read
-- it; `seq` and `trace_id` are copies.
CREATE TABLE IF NOT EXISTS krusta_experiment_results (
    tenant_id     TEXT COLLATE "C" NOT NULL,
    experiment_id TEXT COLLATE "C" NOT NULL,
    item_id       TEXT COLLATE "C" NOT NULL,
    seq           BIGINT NOT NULL CHECK (seq > 0),
    trace_id      TEXT COLLATE "C",
    record        JSON NOT NULL,
    output        JSON,
    PRIMARY KEY (tenant_id, experiment_id, item_id)
);

-- `item_results_since`.
CREATE UNIQUE INDEX IF NOT EXISTS krusta_experiment_results_seq
    ON krusta_experiment_results (tenant_id, experiment_id, seq);

-- Purge tombstones: the run trace ids of the purged results of an item, one row each.
CREATE TABLE IF NOT EXISTS krusta_experiment_tombstones (
    tenant_id  TEXT COLLATE "C" NOT NULL,
    dataset_id TEXT COLLATE "C" NOT NULL,
    item_id    TEXT COLLATE "C" NOT NULL,
    trace_id   TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant_id, dataset_id, item_id, trace_id)
);
