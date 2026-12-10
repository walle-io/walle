-- The parking store (`SqliteParking`) and the backfill store (`SqliteBackfills`) on SQLite, ported
-- from the Postgres migrations 0003, 0004, 0008, 0009, 0012, 0018 and 0019 of `walle-log-sql`, in
-- their final layout. Times are unix microseconds (parking: supplied by the caller; backfills:
-- the process clock); JSON documents and lists are TEXT. Postgres's legacy `backfills.cursor`
-- and the unused `backfill_ranges.filenode` are left out: no SQLite database had the older
-- layouts.

-- One row per parked change. `change` is the serde_json encoding of the Change; `bytes` its
-- length. AUTOINCREMENT: an id is never reused, so a page cursor (`after`) and the ids a pending
-- redelivery recorded never name a later entry.
CREATE TABLE parked (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline TEXT NOT NULL,
    partition INTEGER NOT NULL,
    log_offset INTEGER NOT NULL,
    group_key BLOB NOT NULL,
    change BLOB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('retrying', 'dead')),
    attempts INTEGER NOT NULL,
    next_attempt_at INTEGER,
    last_error TEXT,
    error_kind TEXT CHECK (error_kind IN ('retryable', 'fatal', 'transform')),
    error_status INTEGER,
    created_at INTEGER NOT NULL,
    dead_since INTEGER,
    bytes INTEGER NOT NULL,
    UNIQUE (pipeline, partition, log_offset)
);
-- Blocking heads: the lowest offset per (pipeline, partition, group_key).
CREATE INDEX parked_by_key ON parked (pipeline, partition, group_key, log_offset);
CREATE INDEX parked_by_status ON parked (pipeline, status, next_attempt_at);

-- Tombstones: changes that left the pipeline undelivered. Never holds the payload. `seq` orders
-- tombstones by write (AUTOINCREMENT: never reused).
CREATE TABLE discarded (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline TEXT NOT NULL,
    partition INTEGER NOT NULL,
    log_offset INTEGER NOT NULL,
    group_key BLOB NOT NULL,
    reason TEXT NOT NULL,
    at INTEGER NOT NULL
);
CREATE INDEX discarded_by_pipeline ON discarded (pipeline, seq);

-- The unsettled redelivery of parked entries: the sink transaction `seq` that carries `ids` (a
-- JSON array of parked ids) for one (pipeline, partition), written by the worker with lease
-- `epoch`. At most one row per partition. No foreign key to `parked`, so removing an entry is
-- never blocked by a pending redelivery.
CREATE TABLE parked_redelivery (
    pipeline TEXT NOT NULL,
    partition INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    ids TEXT NOT NULL,
    PRIMARY KEY (pipeline, partition)
);

-- One row per backfill. `seq` is the numeric part of `id` ('bf-' || seq); AUTOINCREMENT, so an
-- id is never handed out twice. `pipelines`, `key` and `key_columns` are JSON arrays of strings
-- (NULL: unset); `gave_up_keys` a JSON array of keys (arrays of strings or nulls), oldest first.
CREATE TABLE backfills (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    source_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    table_name TEXT NOT NULL,
    filter TEXT,
    pipelines TEXT,
    initial TEXT,
    state TEXT NOT NULL
        CHECK (state IN ('pending', 'running', 'completed', 'cancelled', 'failed')),
    rows INTEGER NOT NULL DEFAULT 0,
    chunks INTEGER NOT NULL DEFAULT 0,
    evicted INTEGER NOT NULL DEFAULT 0,
    estimated_rows INTEGER,
    error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    finished_at INTEGER,
    key TEXT,
    parallelism INTEGER,
    key_source TEXT,
    key_columns TEXT,
    gave_up INTEGER NOT NULL DEFAULT 0,
    gave_up_keys TEXT NOT NULL DEFAULT '[]'
);
CREATE INDEX backfills_source_state ON backfills (source_id, state);

-- A backfill's key ranges, each with its own cursor (a JSON array of the last emitted key's text
-- per key column, nulls for NULL), follow-ups (a JSON array of {"key": [...], "attempts": n} in
-- insertion order) and counters. `lo`/`hi` NULL: an open end.
CREATE TABLE backfill_ranges (
    backfill_id TEXT NOT NULL REFERENCES backfills (id) ON DELETE CASCADE,
    range_no INTEGER NOT NULL,
    lo TEXT,
    hi TEXT,
    cursor TEXT,
    exhausted INTEGER NOT NULL DEFAULT 0 CHECK (exhausted IN (0, 1)),
    followups TEXT NOT NULL DEFAULT '[]',
    rows INTEGER NOT NULL DEFAULT 0,
    chunks INTEGER NOT NULL DEFAULT 0,
    evicted INTEGER NOT NULL DEFAULT 0,
    gave_up INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (backfill_id, range_no)
);

-- A row exists once the initial snapshot of (source, key) was created; key is 'source' or
-- 'pipeline:<id>'.
CREATE TABLE initial_snapshots (
    source_id TEXT NOT NULL,
    initial_key TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (source_id, initial_key)
);

-- The throttle of each source's backfill reads, as the source's reader leader last recorded it.
-- One row per source, upserted only when it changes. `reasons` is a JSON array of strings.
CREATE TABLE backfill_throttle (
    source_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    reasons TEXT NOT NULL DEFAULT '[]',
    "limit" INTEGER NOT NULL,
    max INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
