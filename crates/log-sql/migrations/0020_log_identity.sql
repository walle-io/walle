-- The log's durable identity (plan 15, decision L2): one random id per system DB, generated here
-- for an existing log and by `log_meta`'s default for a new one, and never changed. An
-- `exactly_once` sink stores it with its position, so a position that belongs to another log (a
-- moved or recreated system DB) is told apart from this log's. A restored backup keeps the id.
-- Additive: no existing statement reads the column.
ALTER TABLE walle.log_meta ADD COLUMN log_id uuid NOT NULL DEFAULT gen_random_uuid();

-- The consumer groups that already had offsets in this log when it gained its identity (decision
-- L3). A sink position with no identity was written by a binary older than this migration; it is
-- this log's only if the group existed here then, so only these groups accept one. A fresh DB
-- records none.
CREATE TABLE walle.log_identity_legacy (
    grp text PRIMARY KEY
);
INSERT INTO walle.log_identity_legacy SELECT DISTINCT grp FROM walle.consumer_offsets;
