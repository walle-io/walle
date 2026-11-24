-- The backfill state store (`walle_core::backfill::BackfillStore`): one row per backfill, the ids
-- it draws from, and the markers that make the initial snapshot idempotent.
-- Applied together with the log's migrations by `PgLog::connect` and `PgBackfills::connect`.
-- Every time column is unix microseconds read by the store; counts are bigint.

CREATE SEQUENCE walle.backfill_ids;

-- seq is the numeric part of id ('bf-' || seq), kept so listings sort numerically.
CREATE TABLE walle.backfills (
    seq bigint PRIMARY KEY,
    id text NOT NULL UNIQUE,
    source_id text NOT NULL,
    namespace text NOT NULL,
    table_name text NOT NULL,
    filter text,
    pipelines text[],
    initial text,
    state text NOT NULL
        CHECK (state IN ('pending', 'running', 'completed', 'cancelled', 'failed')),
    -- jsonb array of the last emitted key's output text per key column (null elements for NULL).
    cursor jsonb,
    rows bigint NOT NULL DEFAULT 0,
    chunks bigint NOT NULL DEFAULT 0,
    evicted bigint NOT NULL DEFAULT 0,
    estimated_rows bigint,
    error text,
    created_at bigint NOT NULL,
    updated_at bigint NOT NULL,
    finished_at bigint
);

CREATE INDEX backfills_source_state ON walle.backfills (source_id, state);

-- A row exists once the initial snapshot of (source, key) was created; key is 'source' or
-- 'pipeline:<id>'.
CREATE TABLE walle.initial_snapshots (
    source_id text NOT NULL,
    initial_key text NOT NULL,
    created_at bigint NOT NULL,
    PRIMARY KEY (source_id, initial_key)
);
