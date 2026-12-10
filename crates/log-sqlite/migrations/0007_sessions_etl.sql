-- The web UI's sessions (`SqliteSessions`, S9) and etl's state for the Postgres source
-- (`SqliteStateStore` in `walle-source-postgres`, S8), ported from `walle.sessions` (Postgres
-- migration 0014) and etl's own `etl.replication_state`, `etl.replication_progress` and
-- `etl.destination_tables_metadata`. Times are unix microseconds from the process clock.

-- Browser sessions. `data` is the MessagePack session record (tower-sessions-sqlx-store's
-- encoding); `expiry_date` is when it stops loading.
CREATE TABLE sessions (
    id TEXT PRIMARY KEY NOT NULL,
    data BLOB NOT NULL,
    expiry_date INTEGER NOT NULL
);
CREATE INDEX sessions_expiry ON sessions (expiry_date);

-- etl table states, one row per state a table has been in, keyed by etl pipeline id. The current
-- row has `is_current = 1`; `prev` names the row it replaced, which a rollback restores (etl's
-- history chain). `state` is the serde_json encoding of etl's `TableState`. AUTOINCREMENT: an id
-- is never reused, so a `prev` never names a later row.
CREATE TABLE etl_table_state (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline TEXT NOT NULL,
    table_id INTEGER NOT NULL,
    state TEXT NOT NULL,
    prev INTEGER,
    is_current INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX etl_table_state_current ON etl_table_state (pipeline, table_id)
    WHERE is_current = 1;
CREATE INDEX etl_table_state_by_table ON etl_table_state (pipeline, table_id);

-- Durable replication checkpoints per worker. `worker` is `apply` (with `table_id` 0, Postgres's
-- InvalidOid, never a table) or `table_sync`. `lsn` is the u64 LSN's bits as INTEGER, compared in
-- Rust as u64.
CREATE TABLE etl_replication_checkpoint (
    pipeline TEXT NOT NULL,
    worker TEXT NOT NULL CHECK (worker IN ('apply', 'table_sync')),
    table_id INTEGER NOT NULL,
    lsn INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (pipeline, worker, table_id)
);

-- Destination table metadata per source table, as etl stores it: the destination's table id,
-- the schema status with its snapshot ids (`commit:message` text) and replication masks.
CREATE TABLE etl_destination_metadata (
    pipeline TEXT NOT NULL,
    table_id INTEGER NOT NULL,
    destination_table_id TEXT NOT NULL,
    schema_status TEXT NOT NULL CHECK (schema_status IN ('creating', 'applying', 'applied')),
    snapshot_id TEXT NOT NULL,
    replication_mask BLOB NOT NULL,
    previous_snapshot_id TEXT,
    previous_replication_mask BLOB,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (pipeline, table_id)
);
