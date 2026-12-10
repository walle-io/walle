-- The log's durable identity (plan 15, decision L2): one random id per system DB, generated here
-- from `randomblob` as a version 4 UUID and never changed. An `exactly_once` sink stores it with
-- its position, so a position that belongs to another log (a moved or recreated system DB) is
-- told apart from this log's. A copied file keeps the id. Additive: no existing statement reads
-- the column.
ALTER TABLE walle_meta ADD COLUMN log_id TEXT;

-- 8-4-4-4-12 lowercase hex: version nibble 4, variant nibble one of 8, 9, a, b.
UPDATE walle_meta SET log_id = (
    SELECT substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-4' || substr(h, 14, 3) || '-'
        || substr('89ab', (instr('0123456789abcdef', substr(h, 17, 1)) - 1) % 4 + 1, 1)
        || substr(h, 18, 3) || '-' || substr(h, 21, 12)
    FROM (SELECT lower(hex(randomblob(16))) AS h)
);

-- The consumer groups that already had offsets in this log when it gained its identity (decision
-- L3). A sink position with no identity was written by a binary older than this migration; it is
-- this log's only if the group existed here then, so only these groups accept one. A fresh DB
-- records none.
CREATE TABLE log_identity_legacy (
    grp TEXT PRIMARY KEY
);
INSERT INTO log_identity_legacy SELECT DISTINCT grp FROM consumer_offsets;
