-- `SqliteParking::due` under `DeadSkips`: a key's head is its lowest-offset `retrying` entry. With
-- `status` before `log_offset`, that head (and the key's run of retrying entries) is one index
-- seek, never a walk over the key's dead entries. `parked_by_key` (0005) serves `DeadBlocks` and
-- the walk over distinct keys.
CREATE INDEX parked_by_key_status ON parked (pipeline, partition, group_key, status, log_offset);
