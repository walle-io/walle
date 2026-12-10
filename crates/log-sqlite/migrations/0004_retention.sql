-- Log retention on SQLite, ported from the Postgres migrations 0015 and 0017 of `walle-log-sql`.
-- The log start (`log_starts`), floors (`log_floors`) and byte accounting (`next_byte`,
-- `start_byte`) are in 0002. Times are unix microseconds written by walle.

-- Consumer groups whose pipeline no running instance has (D4): when each was first seen so, so
-- the grace before it is forgotten survives restarts.
CREATE TABLE log_orphans (
    grp TEXT PRIMARY KEY,
    first_seen INTEGER NOT NULL
);

-- Every range of entries a pipeline gave up: a floor raise (`floor_raised`) and the worker's skip
-- to it (`skipped`). AUTOINCREMENT: a sequence number is never reused, so a reader's cursor
-- (`after_seq`) never skips a later record. `namespace` is the namespace of the pipeline's
-- stream, NULL when unknown.
CREATE TABLE log_discards (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    pipeline TEXT NOT NULL,
    partition INTEGER NOT NULL,
    from_offset INTEGER NOT NULL,
    to_offset INTEGER NOT NULL,
    entries INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('floor_raised', 'skipped')),
    reason TEXT NOT NULL,
    at INTEGER NOT NULL,
    namespace TEXT
);

CREATE INDEX log_discards_by_pipeline ON log_discards (pipeline, seq);
