-- When a parked entry became dead (unix microseconds from the caller); NULL while retrying.
-- `max_age` (`ParkingStore::expire_dead`) counts from here, not from `created_at`.
ALTER TABLE walle.parked ADD COLUMN dead_since bigint;
-- Entries already dead get the best time known: when they were parked.
UPDATE walle.parked SET dead_since = created_at WHERE status = 'dead';
