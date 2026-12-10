-- walle's durable internal log (`SqliteLog`), ported from the Postgres migrations 0001, 0002,
-- 0015 and 0017 of `walle-log-sql`. Offsets, bytes and epochs are INTEGER (u64 stored as i64);
-- timestamps are unix microseconds written by walle.
--
-- Physical partitions: a namespace is a block `[base, base + partitions)`, `base = slot *
-- partitions`. Slot 0 is the shared range, which on SQLite is always empty and never appended to
-- (no SQLite log predates namespaces), so its `log_legacy` ends are 0. Only `log_heads`,
-- `log_starts` and `log_batches` are keyed by physical partitions; the other tables keep a
-- view's logical partition.

-- Partition count the log was created with. Exactly one row.
CREATE TABLE log_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    partitions INTEGER NOT NULL CHECK (partitions > 0)
);

-- High watermark per physical partition, and the sum of the payload lengths of every batch
-- appended to it (`next_byte`).
CREATE TABLE log_heads (
    partition INTEGER PRIMARY KEY,
    next_offset INTEGER NOT NULL,
    next_byte INTEGER NOT NULL DEFAULT 0
);

-- One row per appended batch covering offsets [start_offset, end_offset). `payload` is the
-- serde_json encoding of the batch's Vec<Change> (as on Postgres); `start_byte` the head's
-- `next_byte` before it.
CREATE TABLE log_batches (
    partition INTEGER NOT NULL,
    start_offset INTEGER NOT NULL,
    end_offset INTEGER NOT NULL,
    payload BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    start_byte INTEGER NOT NULL,
    PRIMARY KEY (partition, start_offset),
    CHECK (end_offset > start_offset)
);

-- The log start (low watermark) per physical partition: the first retained offset,
-- `next_offset` when nothing is retained. Read by `read` (`Truncated`) and `join`; retention
-- moves it in the same transaction as its delete.
CREATE TABLE log_starts (
    partition INTEGER PRIMARY KEY,
    start_offset INTEGER NOT NULL
);

-- Highest epoch seen per writer (fencing domain), across all partitions.
CREATE TABLE writer_epochs (
    writer TEXT PRIMARY KEY,
    epoch INTEGER NOT NULL
);

-- Replay dedupe state per (writer, logical partition): the last appended position and the
-- idempotency keys appended at exactly that position (`keys`: a JSON array of byte arrays).
-- Updated in the append transaction, so it always agrees with log_batches.
CREATE TABLE writer_positions (
    writer TEXT NOT NULL,
    partition INTEGER NOT NULL,
    position BLOB NOT NULL,
    keys TEXT NOT NULL,
    PRIMARY KEY (writer, partition)
);

-- Committed position, highest epoch and owner per (consumer group, logical partition), and the
-- namespace the group reads (NULL until its first join, claim or commit records it).
CREATE TABLE consumer_offsets (
    grp TEXT NOT NULL,
    partition INTEGER NOT NULL,
    next_offset INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    member TEXT NOT NULL,
    namespace TEXT,
    PRIMARY KEY (grp, partition)
);

-- `discard: old`: a group's entries below its floor may be deleted although it has not committed
-- past them. Floors only move up. Read by `LogStore::floor`; raised by retention.
CREATE TABLE log_floors (
    grp TEXT NOT NULL,
    partition INTEGER NOT NULL,
    floor_offset INTEGER NOT NULL,
    raised_at INTEGER NOT NULL,
    reason TEXT NOT NULL CHECK (reason IN ('max_messages', 'max_bytes', 'max_age')),
    PRIMARY KEY (grp, partition)
);

-- Every namespace, the shared range ('', slot 0) included. Slots are allocated monotonically and
-- never reused.
CREATE TABLE log_namespaces (
    namespace TEXT PRIMARY KEY,
    slot INTEGER NOT NULL UNIQUE CHECK (slot >= 0),
    base INTEGER NOT NULL,
    partitions INTEGER NOT NULL CHECK (partitions > 0),
    created_at INTEGER NOT NULL
);

-- The end of each shared partition, where a namespace's partition `i` continues the stream:
-- always (0, 0) on SQLite.
CREATE TABLE log_legacy (
    partition INTEGER PRIMARY KEY,
    end_offset INTEGER NOT NULL,
    end_byte INTEGER NOT NULL
);
