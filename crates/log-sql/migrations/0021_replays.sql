-- Change replay (`walle_core::replay::ReplayStore`): one row per replay, and the ids it draws from.
-- Applied together with the log's migrations by `PgLog::connect` and `PgReplays::from_pool`.
-- Every time column is unix microseconds read by the store; counts are bigint.

-- A replay reads the log under the consumer group `<pipeline>~<replay id>`, so from now on `~`
-- separates the two and no pipeline id may contain it. A group that already does would be taken
-- for a replay's: refuse, naming them.
DO $$
DECLARE
    taken text;
BEGIN
    SELECT string_agg('"' || grp || '"', ', ' ORDER BY grp COLLATE "C") INTO taken
    FROM (SELECT DISTINCT grp FROM walle.consumer_offsets WHERE grp LIKE '%~%') AS groups;
    IF taken IS NOT NULL THEN
        RAISE EXCEPTION 'pipeline ids containing ~ have offsets in this system DB: %; ~ is reserved for replays: with the previous walle version, rename or remove these pipelines and forget their groups (walle log forget-group), then migrate', taken;
    END IF;
END
$$;

-- What the trims of a partition recorded of the batches they deleted, written with the log start in
-- the trim's transaction, so that a replay of a time range knows whether any of it is gone.
-- Unix microseconds. trimmed_newest_us: the newest append time ever deleted (the maximum: append
-- times can be slightly out of offset order). trimmed_to: the log start that trim left; another
-- start was left by a trim that records nothing (an older walle). trimmed_unrecorded_us: when such a
-- one was last found to have run, so batches appended before it may be gone unrecorded.
-- NULL until something is recorded: with the start the partition was created at, nothing was
-- deleted.
ALTER TABLE walle.log_starts
    ADD COLUMN trimmed_newest_us bigint,
    ADD COLUMN trimmed_to bigint,
    ADD COLUMN trimmed_unrecorded_us bigint;

-- The partitions an older version has trimmed: those whose start is not the one they were created
-- at, 0 in the shared range and its end (E_i) in a namespace. What is gone was appended before now:
-- the ALTER waited for every trim in flight and keeps others out until this commits, and a trim
-- deletes only batches that were committed, whose created_at is the start of their transaction. One
-- that an older process trims after this moves the start away from trimmed_to again. Without this a
-- partition that is never trimmed again, as the shared range once it is empty, would stay unknown
-- for ever.
UPDATE walle.log_starts s
SET trimmed_to = s.start_offset,
    trimmed_unrecorded_us = (extract(epoch FROM clock_timestamp()) * 1000000)::bigint
FROM walle.log_legacy l, walle.log_meta m
WHERE l.partition = s.partition % m.partitions
  AND s.start_offset > CASE WHEN s.partition < m.partitions THEN 0 ELSE l.end_offset END;

CREATE SEQUENCE walle.replay_ids;

-- seq is the number in id ('rp-<seq>-<random>', made by `ReplayId::generate`), kept so listings
-- sort numerically. The random part keeps ids apart across a restore, which rewinds the sequence.
CREATE TABLE walle.replays (
    seq bigint PRIMARY KEY,
    id text NOT NULL UNIQUE,
    pipeline text NOT NULL,
    target text,
    -- The log namespace it reads: the pipeline's source id.
    namespace text NOT NULL,
    selection jsonb NOT NULL,
    -- jsonb array of {"partition", "from", "to", "cursor"}; the cursor is set when it ends.
    ranges jsonb NOT NULL,
    tables text[] NOT NULL DEFAULT '{}',
    -- json array of key objects: row data. json, not jsonb, which rewrites numbers (1e16 becomes
    -- 10000000000000000), while a key matches by its numbers' text.
    keys json NOT NULL DEFAULT '[]',
    rate int,
    state text NOT NULL
        CHECK (state IN ('pending', 'running', 'completed', 'cancelled', 'failed')),
    epoch bigint NOT NULL DEFAULT 0,
    delivered bigint NOT NULL DEFAULT 0,
    filtered bigint NOT NULL DEFAULT 0,
    skipped bigint NOT NULL DEFAULT 0,
    -- Whether the run at `epoch` has told all it counted.
    counted boolean NOT NULL DEFAULT false,
    -- What an at_most_once replay committed and may not have delivered: jsonb array of
    -- {"partition", "from", "to", "changes"}.
    undelivered jsonb NOT NULL DEFAULT '[]',
    -- What the run at `epoch` waits for, as JSON; NULL while it goes on, and unless running.
    waiting text,
    error text,
    error_partition int,
    error_offset bigint,
    created_by text,
    created_at bigint NOT NULL,
    updated_at bigint NOT NULL,
    finished_at bigint
);

CREATE INDEX replays_pipeline_state ON walle.replays (pipeline, state);
-- For the runners, which list the replays that have not ended every second. Ended ones are kept, so
-- the table grows and this index does not. A query uses it only if it has this condition as it is.
CREATE INDEX replays_open ON walle.replays (seq) WHERE state IN ('pending', 'running');
