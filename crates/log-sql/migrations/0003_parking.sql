-- The parking store (`walle_core::parking::ParkingStore`): changes a sink failed to take.
-- Applied together with the log's migrations by `PgLog::connect` and `PgParking::connect`.
-- Every time column is unix microseconds supplied by the caller; the store never reads the
-- database clock.

-- One row per parked change. change is the serde_json encoding of the Change; bytes is its length.
CREATE TABLE walle.parked (
    id bigserial PRIMARY KEY,
    pipeline text NOT NULL,
    partition int NOT NULL,
    log_offset bigint NOT NULL,
    group_key bytea NOT NULL,
    change bytea NOT NULL,
    status text NOT NULL CHECK (status IN ('retrying', 'dead')),
    attempts int NOT NULL,
    next_attempt_at bigint,
    last_error text,
    created_at bigint NOT NULL,
    bytes int NOT NULL,
    UNIQUE (pipeline, partition, log_offset)
);
-- Blocking heads: the lowest offset per (pipeline, partition, group_key).
CREATE INDEX parked_by_key ON walle.parked (pipeline, partition, group_key, log_offset);
CREATE INDEX parked_by_status ON walle.parked (pipeline, status, next_attempt_at);

-- Tombstones: changes that left the pipeline undelivered. Never holds the payload.
-- seq orders tombstones by write; rows written by one statement are sequenced in input order.
CREATE TABLE walle.discarded (
    seq bigserial PRIMARY KEY,
    pipeline text NOT NULL,
    partition int NOT NULL,
    log_offset bigint NOT NULL,
    group_key bytea NOT NULL,
    reason text NOT NULL,
    at bigint NOT NULL
);
CREATE INDEX discarded_by_pipeline ON walle.discarded (pipeline, seq);
