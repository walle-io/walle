-- One row per running walle process (`walle_core::instances::InstanceRegistry`, D13), upserted
-- every 5 s with `last_seen = now()`. A row is stale after 30 s, deleted on a clean stop, and
-- deleted by any instance once stale for 1 h. `report` holds the readiness report, counter
-- totals, slot stats and observed pause states.
CREATE TABLE walle.instances (
    id            uuid PRIMARY KEY,
    hostname      text NOT NULL,
    version       text NOT NULL,
    roles         text[] NOT NULL,
    started_at    timestamptz NOT NULL,
    last_seen     timestamptz NOT NULL,
    config_digest text NOT NULL,
    report        jsonb NOT NULL
);
