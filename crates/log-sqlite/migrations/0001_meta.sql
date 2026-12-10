-- Marks the file as a walle system DB: one row, created with the database.
-- `created_at` is unix microseconds.
CREATE TABLE walle_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    kind TEXT NOT NULL CHECK (kind = 'walle-system-db'),
    created_at INTEGER NOT NULL
);

INSERT INTO walle_meta (id, kind, created_at)
VALUES (1, 'walle-system-db', CAST(strftime('%s', 'now') AS INTEGER) * 1000000);
