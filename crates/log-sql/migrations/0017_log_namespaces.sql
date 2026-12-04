-- Per-source log namespaces (plan 12c, decisions N1, N2, N4).
--
-- A namespace is a block of physical partitions `[base, base + partitions)` of the existing log
-- tables, holding one source's entries; `base = slot * partitions`. Slot 0 is the shared range:
-- the partitions `0..N` every source appended to before this migration, frozen from now on.
-- Slots are allocated monotonically and never reused. `PgLog` creates a namespace (its row, and
-- its `log_heads`/`log_starts` rows) on first use.

-- Freezes the heads for the whole migration (decision N4), first: sqlx runs a migration in one
-- transaction, and `EXCLUSIVE` conflicts with the row locks of an append (`SELECT ... FOR UPDATE`
-- and `UPDATE` of a head), so an append of a binary that predates namespaces in flight now is
-- waited for, and its entries are below the `E_i` recorded next, and every later one waits for
-- this transaction and then fails on the `log_heads_frozen` trigger. Plain reads are not blocked.
LOCK TABLE walle.log_heads IN EXCLUSIVE MODE;

CREATE TABLE walle.log_namespaces (
    namespace text PRIMARY KEY,
    slot int NOT NULL UNIQUE CHECK (slot >= 0),
    base int NOT NULL,
    partitions int NOT NULL CHECK (partitions > 0),
    created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO walle.log_namespaces (namespace, slot, base, partitions)
SELECT '', 0, 0, partitions FROM walle.log_meta;

-- The frozen end of each shared partition: `E_i` and its byte count. A namespace's partition `i`
-- continues the stream from there (decision N2). A fresh log records zeros (`PgLog`'s
-- initialization writes them with the head rows).
CREATE TABLE walle.log_legacy (
    partition int PRIMARY KEY,
    end_offset bigint NOT NULL,
    end_byte bigint NOT NULL
);
INSERT INTO walle.log_legacy (partition, end_offset, end_byte)
SELECT partition, next_offset, next_byte FROM walle.log_heads;

-- The namespace a consumer group reads (decision N9; NULL until its first join or claim), and
-- the namespace of a discarded range.
ALTER TABLE walle.consumer_offsets ADD COLUMN namespace text;
ALTER TABLE walle.log_discards ADD COLUMN namespace text;

-- Freezes the shared range (decision N4): a binary that predates namespaces still appends to
-- partitions `0..N`, and its next head update fails here, so its source position is never
-- acknowledged. The trigger's constant `WHEN` clause is evaluated without calling this function,
-- so appends to namespace partitions pay one comparison.
CREATE FUNCTION walle.log_heads_frozen() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'walle: partition % belongs to the frozen shared log range (migration 0017); this binary predates log namespaces', OLD.partition
        USING ERRCODE = 'WL001';
END
$$;

-- For an existing log only: a fresh database has no `log_meta` row yet, and `PgLog`'s
-- initialization creates the trigger with the partition count it is given.
DO $$
DECLARE
    n int;
BEGIN
    SELECT partitions INTO n FROM walle.log_meta;
    IF n IS NOT NULL THEN
        EXECUTE format(
            'CREATE TRIGGER log_heads_frozen BEFORE UPDATE ON walle.log_heads FOR EACH ROW '
            || 'WHEN (OLD.partition < %s) EXECUTE FUNCTION walle.log_heads_frozen()',
            n
        );
    END IF;
END
$$;
