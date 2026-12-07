-- Dataset storage (RFC 0017), dataset version 1. Ids and names use the "C" collation, so
-- they sort byte by byte on every server. `record` is the whole `Dataset` (or
-- `ItemRevision`) as `json`, so it reads back exactly as written; the other columns copy
-- the fields that keys, sorts and counts read. `item_bytes` is the serialized size of the
-- items present at the latest version.
CREATE TABLE IF NOT EXISTS krusta_datasets (
    tenant_id  TEXT COLLATE "C" NOT NULL,
    id         TEXT COLLATE "C" NOT NULL,
    name       TEXT COLLATE "C" NOT NULL,
    item_bytes BIGINT NOT NULL,
    record     JSON NOT NULL,
    PRIMARY KEY (tenant_id, id)
);

CREATE UNIQUE INDEX IF NOT EXISTS krusta_datasets_name ON krusta_datasets (tenant_id, name);

-- One row per item a dataset ever had, until it is purged.
CREATE TABLE IF NOT EXISTS krusta_dataset_items (
    tenant_id  TEXT COLLATE "C" NOT NULL,
    dataset_id TEXT COLLATE "C" NOT NULL,
    item_id    TEXT COLLATE "C" NOT NULL,
    hidden     BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (tenant_id, dataset_id, item_id)
);

-- Every revision of an item; `size` is 0 for a deletion.
CREATE TABLE IF NOT EXISTS krusta_dataset_revisions (
    tenant_id  TEXT COLLATE "C" NOT NULL,
    dataset_id TEXT COLLATE "C" NOT NULL,
    item_id    TEXT COLLATE "C" NOT NULL,
    version    BIGINT NOT NULL,
    deleted    BOOLEAN NOT NULL,
    size       BIGINT NOT NULL,
    record     JSON NOT NULL,
    PRIMARY KEY (tenant_id, dataset_id, item_id, version)
);

-- The versions of a dataset, kept apart from revisions so a purge cannot remove one.
CREATE TABLE IF NOT EXISTS krusta_dataset_versions (
    tenant_id  TEXT COLLATE "C" NOT NULL,
    dataset_id TEXT COLLATE "C" NOT NULL,
    version    BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    changed    BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, dataset_id, version)
);
