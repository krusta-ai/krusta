-- Scores (RFC 0017), score version 1. Ids and names use the "C" collation, so they sort
-- byte by byte on every server. `record` is the whole `ScoreRecord` as `json`; the other
-- columns copy the fields that filters, order and retention read. `created_at` is the
-- time of the first write: a later write of the same id keeps it, and reads take it from
-- this column. `source` is the source kind (`experiment`, `online`, `feedback`,
-- `annotation`); `trace_id` and `run_id` are those the target names, `experiment_id` and
-- `item_id` those of an experiment item, and `queue_id` the queue of a review.
CREATE TABLE IF NOT EXISTS krusta_scores (
    tenant_id     TEXT COLLATE "C" NOT NULL,
    id            TEXT COLLATE "C" NOT NULL,
    created_at    BIGINT NOT NULL,
    scorer        TEXT COLLATE "C" NOT NULL,
    source        TEXT COLLATE "C" NOT NULL,
    trace_id      TEXT COLLATE "C",
    run_id        TEXT COLLATE "C",
    experiment_id TEXT COLLATE "C",
    item_id       TEXT COLLATE "C",
    queue_id      TEXT COLLATE "C",
    author        TEXT COLLATE "C",
    record        JSON NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

-- `list_scores`: newest first, then by id. The filtered indexes keep that order, so a
-- filtered page is an index range too.
CREATE INDEX IF NOT EXISTS krusta_scores_created
    ON krusta_scores (tenant_id, created_at DESC, id);
CREATE INDEX IF NOT EXISTS krusta_scores_trace
    ON krusta_scores (tenant_id, trace_id, created_at DESC, id);
CREATE INDEX IF NOT EXISTS krusta_scores_run
    ON krusta_scores (tenant_id, run_id, created_at DESC, id);
CREATE INDEX IF NOT EXISTS krusta_scores_scorer
    ON krusta_scores (tenant_id, scorer, created_at DESC, id);
CREATE INDEX IF NOT EXISTS krusta_scores_queue
    ON krusta_scores (tenant_id, queue_id, created_at DESC, id);
CREATE INDEX IF NOT EXISTS krusta_scores_experiment
    ON krusta_scores (tenant_id, experiment_id, created_at DESC, id);
-- `delete_item_scores`.
CREATE INDEX IF NOT EXISTS krusta_scores_item
    ON krusta_scores (tenant_id, experiment_id, item_id);
-- `prune_scores` spans tenants (the retention exception of RFC 0011), oldest first, ties
-- by tenant then id.
CREATE INDEX IF NOT EXISTS krusta_scores_retention
    ON krusta_scores (created_at, tenant_id, id);
