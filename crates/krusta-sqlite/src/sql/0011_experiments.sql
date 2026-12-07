-- Experiments (RFC 0017). `record` is the whole `Experiment` as JSON; `dataset_id`,
-- `created_at` and `status` are copies for lists and recovery, kept in step with it.
-- `lease_owner` and `lease_expires_at` hold the experiment's lease (both NULL without
-- one), and `last_seq` the last `seq` given to one of its item results. Text compares
-- with the BINARY collation, so ids sort in byte order.
CREATE TABLE krusta_experiments (
    tenant_id        TEXT NOT NULL,
    id               TEXT NOT NULL,
    dataset_id       TEXT NOT NULL,
    created_at       INTEGER NOT NULL,
    status           TEXT NOT NULL,
    lease_owner      TEXT,
    lease_expires_at INTEGER,
    last_seq         INTEGER NOT NULL DEFAULT 0,
    record           TEXT NOT NULL,
    PRIMARY KEY (tenant_id, id)
) STRICT;

-- `list_experiments`: newest first, then by id, optionally of one dataset.
CREATE INDEX krusta_experiments_created ON krusta_experiments (tenant_id, created_at DESC, id);
CREATE INDEX krusta_experiments_dataset
    ON krusta_experiments (tenant_id, dataset_id, created_at DESC, id);
-- `list_lapsed_experiments` spans tenants: non-terminal experiments, by when their lapse
-- started (lease expiry, else creation), then tenant and id.
CREATE INDEX krusta_experiments_lapse
    ON krusta_experiments (COALESCE(lease_expires_at, created_at), tenant_id, id)
    WHERE status IN ('pending', 'running');

-- One result per item of an experiment. `record` is the `ItemResult` as JSON without its
-- `output`, which `output` holds apart (NULL without one) so comparisons never read it;
-- `seq` and `trace_id` are copies.
CREATE TABLE krusta_experiment_results (
    tenant_id     TEXT NOT NULL,
    experiment_id TEXT NOT NULL,
    item_id       TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    trace_id      TEXT,
    record        TEXT NOT NULL,
    output        TEXT,
    PRIMARY KEY (tenant_id, experiment_id, item_id)
) STRICT;

-- `item_results_since`.
CREATE UNIQUE INDEX krusta_experiment_results_seq
    ON krusta_experiment_results (tenant_id, experiment_id, seq);
-- `purge_item_results`: one item across the experiments of a dataset.
CREATE INDEX krusta_experiment_results_item ON krusta_experiment_results (tenant_id, item_id);

-- Purge tombstones: the run trace ids of the purged results of an item, one row each.
CREATE TABLE krusta_experiment_tombstones (
    tenant_id  TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    item_id    TEXT NOT NULL,
    trace_id   TEXT NOT NULL,
    PRIMARY KEY (tenant_id, dataset_id, item_id, trace_id)
) STRICT;
