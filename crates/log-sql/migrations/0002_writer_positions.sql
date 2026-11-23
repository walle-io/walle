-- Replay dedupe state per (writer, partition): the last appended position and the
-- idempotency keys appended at exactly that position. Updated in the append transaction, so it
-- always agrees with log_batches. See `LogStore::append`.
CREATE TABLE walle.writer_positions (
    writer text NOT NULL,
    partition int NOT NULL,
    position bytea NOT NULL,
    keys bytea[] NOT NULL,
    PRIMARY KEY (writer, partition)
);
