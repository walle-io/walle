-- Browser sessions of the web UI (plan 8b, D9), read and written by tower-sessions-sqlx-store's
-- `PostgresStore` (schema `walle`, table `sessions`). The shape is exactly the store's own; its
-- `migrate()` is never called, so this migration (and the downgrade guard) owns the table.
-- `data` is the MessagePack session record; `expiry_date` is when it stops loading. Every API
-- instance deletes expired rows every 10 minutes.
CREATE TABLE walle.sessions (
    id          text PRIMARY KEY NOT NULL,
    data        bytea NOT NULL,
    expiry_date timestamptz NOT NULL
);

CREATE INDEX sessions_expiry ON walle.sessions (expiry_date);
