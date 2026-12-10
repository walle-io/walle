-- The audit log, instance registry, pipeline controls and schema registry on SQLite, ported from
-- the Postgres migrations 0005-0007, 0010, 0011 and 0013 of `walle-log-sql`. Times are unix
-- microseconds written by walle (never CURRENT_TIMESTAMP); JSON documents and lists are TEXT.

-- Audit log of management API mutations. AUTOINCREMENT: an id is never reused, even after a
-- prune of the newest rows. `source_addr` is the textual IP address.
CREATE TABLE audit (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    at          INTEGER NOT NULL,
    finished_at INTEGER,
    actor       TEXT NOT NULL,
    actor_kind  TEXT NOT NULL,
    action      TEXT NOT NULL,
    resource    TEXT NOT NULL,
    request_id  TEXT NOT NULL,
    source_addr TEXT NOT NULL,
    params      TEXT NOT NULL,
    result      TEXT NOT NULL CHECK (result IN ('started','ok','error','denied')),
    status      INTEGER,
    detail      TEXT
);
CREATE INDEX audit_at ON audit (at);

-- One row per running walle process. `id` is the hyphenated uuid, `roles` a JSON array of
-- strings, `report` a JSON document.
CREATE TABLE instances (
    id            TEXT PRIMARY KEY,
    hostname      TEXT NOT NULL,
    version       TEXT NOT NULL,
    roles         TEXT NOT NULL,
    started_at    INTEGER NOT NULL,
    last_seen     INTEGER NOT NULL,
    config_digest TEXT NOT NULL,
    report        TEXT NOT NULL
);

-- One row per pipeline an operator paused or resumed. A pipeline without a row is not paused.
CREATE TABLE pipeline_controls (
    pipeline   TEXT PRIMARY KEY,
    paused     INTEGER NOT NULL CHECK (paused IN (0, 1)),
    reason     TEXT,
    changed_by TEXT NOT NULL,
    changed_at INTEGER NOT NULL
);

-- Table schema history, versioned per (source_id, namespace, table_name) from 1. `columns` is the
-- serde_json encoding of the Vec<Column>; `fingerprint` its blake3 hash; positions are BLOBs
-- compared bytewise (the order of `Position`). A forgotten version leaves the history but keeps
-- its number.
CREATE TABLE schemas (
    source_id      TEXT NOT NULL,
    namespace      TEXT NOT NULL,
    table_name     TEXT NOT NULL,
    version        INTEGER NOT NULL CHECK (version >= 1),
    fingerprint    BLOB NOT NULL,
    columns        TEXT NOT NULL,
    first_position BLOB NOT NULL,
    last_position  BLOB NOT NULL,
    created_at     INTEGER NOT NULL,
    forgotten      INTEGER NOT NULL DEFAULT 0 CHECK (forgotten IN (0, 1)),
    PRIMARY KEY (source_id, namespace, table_name, version),
    UNIQUE (source_id, namespace, table_name, fingerprint)
);
