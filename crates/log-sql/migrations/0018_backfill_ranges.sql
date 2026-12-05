-- Range-shaped backfill state (`walle_core::backfill`): a backfill reads its table in one or more
-- key ranges, each with its own cursor, follow-up set and counters. Additive: the columns and
-- the table are new, and `walle.backfills.cursor` stays as 4a left it (no longer written).

ALTER TABLE walle.backfills
    ADD COLUMN key text[],             -- operator-declared key columns
    ADD COLUMN parallelism int,
    ADD COLUMN key_source text,        -- primary_key | replica_identity | declared | ctid
    ADD COLUMN key_columns text[],     -- NULL: resolve them again at the next chunk
    ADD COLUMN gave_up bigint NOT NULL DEFAULT 0,
    -- jsonb array of the most recent given-up keys (arrays of text), oldest first, at most 100.
    ADD COLUMN gave_up_keys jsonb NOT NULL DEFAULT '[]';

CREATE TABLE walle.backfill_ranges (
    backfill_id text NOT NULL REFERENCES walle.backfills (id) ON DELETE CASCADE,
    range_no int NOT NULL,
    lo text,                           -- NULL: open end
    hi text,
    -- jsonb array of the last emitted key's output text per key column (null elements for NULL).
    cursor jsonb,
    exhausted boolean NOT NULL DEFAULT false,
    -- jsonb array of {"key": [...], "attempts": n} in insertion order.
    followups jsonb NOT NULL DEFAULT '[]',
    rows bigint NOT NULL DEFAULT 0,
    chunks bigint NOT NULL DEFAULT 0,
    evicted bigint NOT NULL DEFAULT 0,
    gave_up bigint NOT NULL DEFAULT 0,
    filenode bigint,
    PRIMARY KEY (backfill_id, range_no)
);

-- A 4a backfill in flight resumes where it was: its cursor becomes range 0's. The key columns
-- stay NULL, which is 4a's behaviour (resolve the primary key at the next chunk).
UPDATE walle.backfills SET key_source = 'primary_key'
WHERE state IN ('pending', 'running') AND cursor IS NOT NULL;

INSERT INTO walle.backfill_ranges (backfill_id, range_no, cursor, rows, chunks, evicted)
SELECT id, 0, cursor, rows, chunks, evicted
FROM walle.backfills
WHERE state IN ('pending', 'running') AND cursor IS NOT NULL;
