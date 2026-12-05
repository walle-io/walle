-- The throttle of each source's backfill reads (`walle_core::backfill::ThrottleView`), as the
-- source's reader leader last recorded it, so a process that does not lead the source (the API in
-- distributed mode) can show it. One row per source, upserted only when it changes. Additive.

CREATE TABLE walle.backfill_throttle (
    source_id text PRIMARY KEY,
    state text NOT NULL,                  -- running | throttled | paused
    reasons text[] NOT NULL DEFAULT '{}', -- the signals that throttled or paused the reads
    "limit" int NOT NULL,                 -- chunk reads allowed at once
    max int NOT NULL,                     -- the source's backfill.max_connections
    updated_at bigint NOT NULL            -- unix microseconds, when the row last changed
);
