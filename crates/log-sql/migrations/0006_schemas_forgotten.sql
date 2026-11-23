-- `SchemaRegistry::forget`: a forgotten version leaves the history but still resolves by number
-- (changes already in the log carry it), and its number is never reused. Registering its column
-- list again brings it back with the new first_position.
ALTER TABLE walle.schemas ADD COLUMN forgotten boolean NOT NULL DEFAULT false;
