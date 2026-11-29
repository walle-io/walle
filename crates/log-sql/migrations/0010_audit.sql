-- The audit log of management API mutations (`walle_core::audit::AuditStore`, D12): a row is
-- inserted as 'started' before the mutation runs and updated to 'ok' or 'error' after it; a
-- refused mutation is one 'denied' row. `params` never holds payloads. Rows older than
-- `api.audit.retention` are pruned by every API instance.
CREATE TABLE walle.audit (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at          timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    actor       text NOT NULL,
    actor_kind  text NOT NULL,
    action      text NOT NULL,
    resource    text NOT NULL,        -- e.g. "pipeline:orders", "backfill:42", "global"
    request_id  text NOT NULL,
    source_addr inet NOT NULL,
    params      jsonb NOT NULL,
    result      text NOT NULL CHECK (result IN ('started','ok','error','denied')),
    status      smallint,
    detail      text
);
CREATE INDEX audit_at ON walle.audit (at);
