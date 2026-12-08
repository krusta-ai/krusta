-- Annotation queues (RFC 0017). `record` is the whole `AnnotationQueue` or `QueueEntry` as
-- JSON; the other columns are copies for keys, order and filters, kept in step with it.
CREATE TABLE krusta_annotation_queues (
    tenant_id  TEXT NOT NULL,
    id         TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    record     TEXT NOT NULL,
    PRIMARY KEY (tenant_id, id)
) STRICT;

-- `list_queues`: newest first, then by id.
CREATE INDEX krusta_annotation_queues_created
    ON krusta_annotation_queues (tenant_id, created_at DESC, id);

-- One row per trace in a queue. `status` is the wire name (`needs_review`, `reviewed`).
CREATE TABLE krusta_queue_entries (
    tenant_id TEXT NOT NULL,
    queue_id  TEXT NOT NULL,
    trace_id  TEXT NOT NULL,
    added_at  INTEGER NOT NULL,
    status    TEXT NOT NULL,
    record    TEXT NOT NULL,
    PRIMARY KEY (tenant_id, queue_id, trace_id)
) STRICT;

-- `list_queue_entries`: oldest first, then by trace id, with or without a status.
CREATE INDEX krusta_queue_entries_added
    ON krusta_queue_entries (tenant_id, queue_id, added_at, trace_id);
CREATE INDEX krusta_queue_entries_status
    ON krusta_queue_entries (tenant_id, queue_id, status, added_at, trace_id);

-- `submit_review` deletes a reviewer's records of one trace in one queue.
CREATE INDEX krusta_scores_review ON krusta_scores (tenant_id, queue_id, trace_id, author);
