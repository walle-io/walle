-- One row per pipeline an operator paused or resumed (`walle_core::control::ControlStore`, D19).
-- A pipeline without a row is not paused. Every change is followed, in the same transaction, by
-- `NOTIFY walle_control, '<pipeline>'`; each process LISTENs, re-reads every row on a
-- notification and on reconnect, and polls as a fallback.
CREATE TABLE walle.pipeline_controls (
    pipeline   text PRIMARY KEY,
    paused     boolean NOT NULL,
    reason     text,
    changed_by text NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT now()
);
