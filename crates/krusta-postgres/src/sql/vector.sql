-- Schema of `PostgresVectorStore`. Idempotent. Needs the pgvector extension, which must be
-- visible on the connection's search_path (it is usually installed in `public`).

CREATE EXTENSION IF NOT EXISTS vector;

-- One row per index. Index names are arbitrary strings, so they are stored as data and
-- always passed as bound parameters, never interpolated into SQL.
CREATE TABLE IF NOT EXISTS krusta_vector_indexes (
    name       TEXT PRIMARY KEY,
    dimensions INTEGER NOT NULL CHECK (dimensions > 0),
    metric     TEXT NOT NULL CHECK (metric IN ('cosine', 'euclidean', 'dot_product'))
);

-- Records of every index. The `vector` column has no fixed dimension so that indexes of
-- different sizes share the table; the dimension is checked against the registry.
CREATE TABLE IF NOT EXISTS krusta_vectors (
    index_name TEXT NOT NULL REFERENCES krusta_vector_indexes (name) ON DELETE CASCADE,
    id         TEXT NOT NULL,
    embedding  vector NOT NULL,
    metadata   JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (index_name, id)
);
