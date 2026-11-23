-- `TableSchema::last_position`: the greatest position a version was registered at, i.e. where the
-- stream last switched to it (a column set sighted again after a schema change and its revert).
-- The reader seeds by it. Existing rows start at their first_position.
ALTER TABLE walle.schemas ADD COLUMN last_position bytea;
UPDATE walle.schemas SET last_position = first_position;
ALTER TABLE walle.schemas ALTER COLUMN last_position SET NOT NULL;
