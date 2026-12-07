-- Datasets (RFC 0017). `record` is the whole `Dataset` as JSON, kept in step with the
-- columns; `name` is a copy for the unique index and the order of `list_datasets`, and
-- `item_bytes` the serialized size of the items present at the latest version. Text
-- compares with the BINARY collation, so ids and names sort in byte order.
CREATE TABLE krusta_datasets (
    tenant_id  TEXT NOT NULL,
    id         TEXT NOT NULL,
    name       TEXT NOT NULL,
    item_bytes INTEGER NOT NULL,
    record     TEXT NOT NULL,
    PRIMARY KEY (tenant_id, id)
) STRICT;

CREATE UNIQUE INDEX krusta_datasets_name ON krusta_datasets (tenant_id, name);

-- One row per item a dataset ever had, until it is purged. `hidden` is 1 once
-- `hide_item` ran.
CREATE TABLE krusta_dataset_items (
    tenant_id  TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    item_id    TEXT NOT NULL,
    hidden     INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, dataset_id, item_id)
) STRICT;

-- Every revision of an item. `record` is the whole `ItemRevision` as JSON; `deleted` is 1
-- for a deletion, and `size` the serialized size of its item (0 for a deletion).
CREATE TABLE krusta_dataset_revisions (
    tenant_id  TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    item_id    TEXT NOT NULL,
    version    INTEGER NOT NULL,
    deleted    INTEGER NOT NULL,
    size       INTEGER NOT NULL,
    record     TEXT NOT NULL,
    PRIMARY KEY (tenant_id, dataset_id, item_id, version)
) STRICT;

-- The versions of a dataset, kept apart from revisions so a purge cannot remove one.
CREATE TABLE krusta_dataset_versions (
    tenant_id  TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    version    INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    changed    INTEGER NOT NULL,
    PRIMARY KEY (tenant_id, dataset_id, version)
) STRICT;
