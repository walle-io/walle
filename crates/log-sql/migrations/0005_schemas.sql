-- Table schema history (`walle_core::schema::SchemaRegistry`): every distinct column list a source
-- has shown for a table, versioned per (source_id, namespace, table_name) from 1.
-- Applied together with the log's migrations by `PgLog::connect` and `PgSchemaRegistry::connect`.

-- columns is the serde_json encoding of the Vec<Column>; fingerprint is its blake3 hash
-- (`walle_core::schema::fingerprint`). first_position is the position of the first change seen
-- with this version; created_at is unix microseconds at registration.
CREATE TABLE walle.schemas (
    source_id text NOT NULL,
    namespace text NOT NULL,
    table_name text NOT NULL,
    version int NOT NULL CHECK (version >= 1),
    fingerprint bytea NOT NULL,
    columns jsonb NOT NULL,
    first_position bytea NOT NULL,
    created_at bigint NOT NULL,
    PRIMARY KEY (source_id, namespace, table_name, version),
    UNIQUE (source_id, namespace, table_name, fingerprint)
);
