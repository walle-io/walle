-- Log retention and backlog limits (plan 10).

-- Byte accounting: a running byte offset per partition. Each batch records the sum of the payload
-- lengths before it (`start_byte`), and the head the sum over every batch appended
-- (`next_byte`), written by the append that already holds the head row lock. Backlog bytes are
-- differences of the two.
ALTER TABLE walle.log_heads ADD COLUMN next_byte bigint NOT NULL DEFAULT 0;
ALTER TABLE walle.log_batches ADD COLUMN start_byte bigint;

UPDATE walle.log_batches AS b
SET start_byte = r.start_byte
FROM (
    SELECT partition, start_offset,
           COALESCE(sum(octet_length(payload)) OVER (
               PARTITION BY partition ORDER BY start_offset
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ), 0) AS start_byte
    FROM walle.log_batches
) AS r
WHERE b.partition = r.partition AND b.start_offset = r.start_offset;

ALTER TABLE walle.log_batches ALTER COLUMN start_byte SET NOT NULL;

UPDATE walle.log_heads AS h
SET next_byte = t.total
FROM (
    SELECT partition, sum(octet_length(payload)) AS total
    FROM walle.log_batches
    GROUP BY partition
) AS t
WHERE h.partition = t.partition;

-- The log start (low watermark) per partition: the first retained offset, `next_offset` when
-- nothing is retained. Trims move it in the same transaction as their delete, holding the row
-- `FOR UPDATE`; `LogStore::join` reads it `FOR SHARE`.
CREATE TABLE walle.log_starts (
    partition int PRIMARY KEY,
    start_offset bigint NOT NULL
);

INSERT INTO walle.log_starts (partition, start_offset)
SELECT h.partition,
       COALESCE(
           (SELECT min(b.start_offset) FROM walle.log_batches AS b WHERE b.partition = h.partition),
           h.next_offset
       )
FROM walle.log_heads AS h;

-- `discard: old`: a group's entries below its floor may be deleted although it has not committed
-- past them. Floors only move up.
CREATE TABLE walle.log_floors (
    grp text,
    partition int,
    floor_offset bigint NOT NULL,
    raised_at timestamptz NOT NULL DEFAULT now(),
    reason text NOT NULL CHECK (reason IN ('max_messages', 'max_bytes', 'max_age')),
    PRIMARY KEY (grp, partition)
);

-- Consumer groups whose pipeline no running instance has (D4): when each was first seen so, by
-- the system DB's clock, so the grace before it is forgotten survives restarts.
CREATE TABLE walle.log_orphans (
    grp text PRIMARY KEY,
    first_seen timestamptz NOT NULL DEFAULT now()
);

-- Every range of entries a pipeline gave up: a floor raise (`floor_raised`) and the worker's skip
-- to it (`skipped`).
CREATE TABLE walle.log_discards (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline text NOT NULL,
    partition int NOT NULL,
    from_offset bigint NOT NULL,
    to_offset bigint NOT NULL,
    entries bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('floor_raised', 'skipped')),
    reason text NOT NULL,
    at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX log_discards_by_pipeline ON walle.log_discards (pipeline, seq);

-- Retention deletes from the front of `log_batches` continuously: vacuum it (and its TOAST table)
-- after every 1000 dead rows, without the cost-based delay (D1).
ALTER TABLE walle.log_batches SET (
    autovacuum_vacuum_scale_factor = 0,
    autovacuum_vacuum_threshold = 1000,
    autovacuum_vacuum_cost_delay = 0,
    toast.autovacuum_vacuum_scale_factor = 0,
    toast.autovacuum_vacuum_threshold = 1000,
    toast.autovacuum_vacuum_cost_delay = 0
);
