-- Tenants (RFC 0011): `tenant_id` becomes the first column of every key of the vector
-- store, so an index name is unique per tenant. Indexes record no owner, so every
-- existing index and record stays in `default`. `ADD COLUMN ... DEFAULT 'default'` writes
-- no row (Postgres 11+); the defaults are dropped at the end, so every later write names
-- its tenant. Constraints have Postgres's default names, as `vector.sql` created them.

ALTER TABLE krusta_vector_indexes ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE krusta_vectors ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';

ALTER TABLE krusta_vectors DROP CONSTRAINT krusta_vectors_index_name_fkey;
ALTER TABLE krusta_vectors DROP CONSTRAINT krusta_vectors_pkey;
ALTER TABLE krusta_vector_indexes DROP CONSTRAINT krusta_vector_indexes_pkey;
ALTER TABLE krusta_vector_indexes ADD PRIMARY KEY (tenant_id, name);
ALTER TABLE krusta_vectors ADD PRIMARY KEY (tenant_id, index_name, id);
ALTER TABLE krusta_vectors ADD FOREIGN KEY (tenant_id, index_name)
    REFERENCES krusta_vector_indexes (tenant_id, name) ON DELETE CASCADE;

ALTER TABLE krusta_vector_indexes ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE krusta_vectors ALTER COLUMN tenant_id DROP DEFAULT;
