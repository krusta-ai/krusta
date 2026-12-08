-- Annotation queues (RFC 0017), score version 2. Ids use the "C" collation, so they sort
-- byte by byte on every server. `record` is the whole `AnnotationQueue` or `QueueEntry`
-- as `json`; the other columns are copies for keys, order and filters, kept in step with
-- it.
CREATE TABLE IF NOT EXISTS krusta_annotation_queues (
    tenant_id  TEXT COLLATE "C" NOT NULL,
    id         TEXT COLLATE "C" NOT NULL,
    created_at BIGINT NOT NULL,
    record     JSON NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

-- `list_queues`: newest first, then by id.
CREATE INDEX IF NOT EXISTS krusta_annotation_queues_created
    ON krusta_annotation_queues (tenant_id, created_at DESC, id);

-- One row per trace in a queue. `status` is the wire name (`needs_review`, `reviewed`).
CREATE TABLE IF NOT EXISTS krusta_queue_entries (
    tenant_id TEXT COLLATE "C" NOT NULL,
    queue_id  TEXT COLLATE "C" NOT NULL,
    trace_id  TEXT COLLATE "C" NOT NULL,
    added_at  BIGINT NOT NULL,
    status    TEXT COLLATE "C" NOT NULL,
    record    JSON NOT NULL,
    PRIMARY KEY (tenant_id, queue_id, trace_id)
);

-- `list_queue_entries`: oldest first, then by trace id, with or without a status.
CREATE INDEX IF NOT EXISTS krusta_queue_entries_added
    ON krusta_queue_entries (tenant_id, queue_id, added_at, trace_id);
CREATE INDEX IF NOT EXISTS krusta_queue_entries_status
    ON krusta_queue_entries (tenant_id, queue_id, status, added_at, trace_id);

-- `submit_review` deletes a reviewer's records of one trace in one queue. Only reviews
-- have a `queue_id`, so the index holds only them. Building it blocks writes to
-- `krusta_scores` until the migration commits.
CREATE INDEX IF NOT EXISTS krusta_scores_review
    ON krusta_scores (tenant_id, queue_id, trace_id) WHERE queue_id IS NOT NULL;
