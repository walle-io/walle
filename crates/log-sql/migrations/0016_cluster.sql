-- Epoch-fenced leases and membership for distributed mode (plan 12, D3). `holder` is NULL once
-- a lease is released; the row, and so its epoch, stays. Times are on the system DB's clock.
CREATE TABLE walle.leases (
    name text PRIMARY KEY,
    holder uuid,
    epoch bigint NOT NULL,
    acquired_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL
);

-- The members of each scope (for example `workers:<pipeline>`), refreshed with the leases.
CREATE TABLE walle.members (
    scope text NOT NULL,
    member uuid NOT NULL,
    joined_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    items text[] NOT NULL,
    digest text NOT NULL,
    PRIMARY KEY (scope, member)
);

CREATE INDEX members_by_member ON walle.members (member);
