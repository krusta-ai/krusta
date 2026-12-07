-- Scores (RFC 0017). `record` is the whole `ScoreRecord` as JSON; the other columns are
-- copies for filters, order and retention, kept in step with it. `source` is the source
-- kind (`experiment`, `online`, `feedback`, `annotation`); `trace_id` and `run_id` are
-- those the target names, `experiment_id` and `item_id` those of an experiment item, and
-- `queue_id` the queue of a review. Text compares with the BINARY collation, so ids sort
-- in byte order.
CREATE TABLE krusta_scores (
    tenant_id     TEXT NOT NULL,
    id            TEXT NOT NULL,
    created_at    INTEGER NOT NULL,
    scorer        TEXT NOT NULL,
    source        TEXT NOT NULL,
    trace_id      TEXT,
    run_id        TEXT,
    experiment_id TEXT,
    item_id       TEXT,
    queue_id      TEXT,
    author        TEXT,
    record        TEXT NOT NULL,
    PRIMARY KEY (tenant_id, id)
) STRICT;

-- `list_scores`: newest first, then by id. The filtered indexes keep that order, so a
-- filtered page is an index range too.
CREATE INDEX krusta_scores_created ON krusta_scores (tenant_id, created_at DESC, id);
CREATE INDEX krusta_scores_trace ON krusta_scores (tenant_id, trace_id, created_at DESC, id);
CREATE INDEX krusta_scores_run ON krusta_scores (tenant_id, run_id, created_at DESC, id);
CREATE INDEX krusta_scores_scorer ON krusta_scores (tenant_id, scorer, created_at DESC, id);
CREATE INDEX krusta_scores_queue ON krusta_scores (tenant_id, queue_id, created_at DESC, id);
CREATE INDEX krusta_scores_experiment ON krusta_scores (tenant_id, experiment_id, created_at DESC, id);
-- `delete_item_scores`.
CREATE INDEX krusta_scores_item ON krusta_scores (tenant_id, experiment_id, item_id);
-- `prune_scores` spans tenants (the retention exception of RFC 0011), oldest first, ties
-- by tenant then id.
CREATE INDEX krusta_scores_retention ON krusta_scores (created_at, tenant_id, id);
