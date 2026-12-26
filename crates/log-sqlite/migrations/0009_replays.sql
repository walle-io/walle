-- Change replay (`SqliteReplays`), ported from the Postgres migration 0021 of `walle-log-sql`.
-- Times are unix microseconds written by walle; JSON documents and lists are TEXT.

-- A replay reads the log under the consumer group `<pipeline>~<replay id>`, so from now on `~`
-- separates the two and no pipeline id may contain it. A group that already does would be taken
-- for a replay's: refuse, naming them. SQLite raises an error of its own only in a trigger, so
-- one on a table made for it does; both are dropped again, and a refusal rolls the whole
-- migration back.
CREATE TABLE replays_guard (taken TEXT);
CREATE TRIGGER replays_guard_raise BEFORE INSERT ON replays_guard WHEN NEW.taken IS NOT NULL
BEGIN
    SELECT RAISE(ABORT, 'pipeline ids containing ~ have offsets in this system DB: '
        || NEW.taken
        || '; ~ is reserved for replays: with the previous walle version, rename or remove these '
        || 'pipelines and forget their groups (walle log forget-group), then migrate');
END;
INSERT INTO replays_guard (taken)
SELECT group_concat('"' || grp || '"', ', ' ORDER BY grp)
FROM (SELECT DISTINCT grp FROM consumer_offsets WHERE grp LIKE '%~%');
DROP TABLE replays_guard;

-- What the trims of a partition recorded of the batches they deleted, written with the log start in
-- the trim's transaction, so that a replay of a time range knows whether any of it is gone.
-- `trimmed_newest_us`: the newest append time ever deleted (the maximum: append times can be
-- slightly out of offset order). `trimmed_to`: the log start that trim left; another start was left
-- by a trim that records nothing (an older walle). `trimmed_unrecorded_us`: when such a one was last
-- found to have run, so batches appended before it may be gone unrecorded. NULL until something is
-- recorded: with the start the partition was created at, nothing was deleted.
ALTER TABLE log_starts ADD COLUMN trimmed_newest_us INTEGER;
ALTER TABLE log_starts ADD COLUMN trimmed_to INTEGER;
ALTER TABLE log_starts ADD COLUMN trimmed_unrecorded_us INTEGER;

-- The partitions an older version has trimmed: every partition was created at 0 (the ends in
-- `log_legacy` are 0). What is gone was appended before now, as this migration holds the writer.
-- SQLite's clock has milliseconds, so the time is rounded up.
UPDATE log_starts
SET trimmed_to = start_offset,
    trimmed_unrecorded_us = CAST(round(unixepoch('subsec') * 1000) AS INTEGER) * 1000 + 1000
WHERE start_offset > 0;

-- One row per replay. `seq` is the number in `id` ('rp-<seq>-<random>', made by
-- `ReplayId::generate`); AUTOINCREMENT, so a number is not handed out twice, except after a
-- restore, where the random part keeps the ids apart. `namespace` is the pipeline's source id;
-- `selection` a JSON document, `ranges` a JSON array of {"partition", "from", "to", "cursor"} (the
-- cursor is set when it ends), `tables` a JSON array of strings, `keys` a JSON array of key objects
-- (row data). `counted` is whether the run at `epoch` has told all it counted. `undelivered` is
-- what an at_most_once replay committed and may not have delivered: a JSON array of
-- {"partition", "from", "to", "changes"}. `waiting` is what the run at `epoch` waits for, a JSON
-- document; NULL while it goes on, and unless running.
CREATE TABLE replays (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    pipeline TEXT NOT NULL,
    target TEXT,
    namespace TEXT NOT NULL,
    selection TEXT NOT NULL,
    ranges TEXT NOT NULL,
    tables TEXT NOT NULL DEFAULT '[]',
    keys TEXT NOT NULL DEFAULT '[]',
    rate INTEGER,
    state TEXT NOT NULL
        CHECK (state IN ('pending', 'running', 'completed', 'cancelled', 'failed')),
    epoch INTEGER NOT NULL DEFAULT 0,
    delivered INTEGER NOT NULL DEFAULT 0,
    filtered INTEGER NOT NULL DEFAULT 0,
    skipped INTEGER NOT NULL DEFAULT 0,
    counted INTEGER NOT NULL DEFAULT 0,
    undelivered TEXT NOT NULL DEFAULT '[]',
    waiting TEXT,
    error TEXT,
    error_partition INTEGER,
    error_offset INTEGER,
    created_by TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    finished_at INTEGER
);

CREATE INDEX replays_pipeline_state ON replays (pipeline, state);
-- For the runner, which lists the replays that have not ended every second. Ended ones are kept, so
-- the table grows and this index does not. A query uses it only if it has this condition as it is.
CREATE INDEX replays_open ON replays (seq) WHERE state IN ('pending', 'running');
