-- The unsettled redelivery of parked entries (`ParkingStore::begin_redelivery`): the sink
-- transaction `seq` that carries `ids` for one (pipeline, partition), kept until the worker learns
-- whether it committed. At most one row per partition. `epoch` is the consumer lease epoch of the
-- worker that wrote the row: a row is only finished or abandoned by its (seq, epoch), so a row a
-- fenced worker left behind is told apart from the current worker's own.
-- `ids` has no foreign key to `walle.parked` (an array cannot have one), so deleting a parked
-- entry (`dlq skip`) is never blocked by a pending redelivery; `finish_redelivery` ignores ids
-- that are already gone.
CREATE TABLE walle.parked_redelivery (
    pipeline text NOT NULL,
    partition int NOT NULL,
    seq bigint NOT NULL,
    epoch bigint NOT NULL,
    ids bigint[] NOT NULL,
    PRIMARY KEY (pipeline, partition)
);
