-- The structured part of a parked entry's last error (D9): its kind and the sink's protocol
-- status (the webhook's HTTP status), kept beside `last_error` so they can be shown to callers
-- that may not read the message, which can hold row values.
-- NULL error_kind reads as `unknown`: the entry never failed, or was written before this
-- migration.
ALTER TABLE walle.parked
    ADD COLUMN error_kind text CHECK (error_kind IN ('retryable', 'fatal', 'transform')),
    ADD COLUMN error_status smallint;
