-- walle's durable internal log. Applied by `PgLog::connect` with `search_path = walle`, so
-- sqlx's own `_sqlx_migrations` bookkeeping also lives in the `walle` schema.

-- Partition count the log was created with. Exactly one row.
CREATE TABLE walle.log_meta (
    partitions int NOT NULL CHECK (partitions > 0)
);
CREATE UNIQUE INDEX log_meta_singleton ON walle.log_meta ((true));

-- High watermark per partition. Appends lock this row until commit, which serializes writers of
-- a partition and makes batches commit in offset order.
CREATE TABLE walle.log_heads (
    partition int PRIMARY KEY,
    next_offset bigint NOT NULL
);

-- One row per appended batch covering offsets [start_offset, end_offset).
-- payload is the serde_json encoding of the batch's Vec<Change>.
CREATE TABLE walle.log_batches (
    partition int NOT NULL,
    start_offset bigint NOT NULL,
    end_offset bigint NOT NULL,
    payload bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (partition, start_offset),
    CHECK (end_offset > start_offset)
);

-- Highest epoch seen per writer (fencing domain), across all partitions.
CREATE TABLE walle.writer_epochs (
    writer text PRIMARY KEY,
    epoch bigint NOT NULL
);

-- Committed position and highest successful-commit epoch per (consumer group, partition).
CREATE TABLE walle.consumer_offsets (
    grp text NOT NULL,
    partition int NOT NULL,
    next_offset bigint NOT NULL,
    epoch bigint NOT NULL,
    member text NOT NULL,
    PRIMARY KEY (grp, partition)
);
