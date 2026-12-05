import { Link } from "@tanstack/react-router";
import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import { Card } from "../../components/ui/card";
import { formatAgo, formatBytes } from "../../components/ui/format";
import { Sparkline } from "../../components/ui/sparkline";
import { Stat, StatGroup } from "../../components/ui/stat";
import { ThrottleBadge } from "../backfills/throttle-badge";
import { BlockedBanner } from "./log-card";
import { Rate } from "./rate";
import { useRateHistory } from "./use-rate-history";

type SourceStatus = components["schemas"]["SourceStatus"];

/** Who reads the source in a cluster (D11): the leader and how many standbys wait. */
function LeaderLine({ source: s }: { source: SourceStatus }) {
  const standbys = s.standbys?.length ?? 0;
  return (
    <p className="mb-3 flex flex-wrap items-center gap-2 text-sm">
      {s.leader ? (
        <span>
          leader: {s.leader.hostname ?? s.leader.instance} (since{" "}
          <time dateTime={s.leader.since}>{formatAgo(s.leader.since)}</time>)
        </span>
      ) : (
        <Badge tone="failing">no leader</Badge>
      )}
      {s.leader?.halted ? (
        <Badge tone="failing">halted: {s.leader.halted}</Badge>
      ) : null}
      <span className="text-muted">
        {standbys} standby{standbys === 1 ? "" : "s"}
      </span>
    </p>
  );
}

/** One source: its slot, how far the slot lags, and the rate its readers read at. */
export function SourceCard({
  source: s,
  stamp,
}: {
  source: SourceStatus;
  stamp?: number;
}) {
  const rate = s.rates.changes_per_sec;
  const history = useRateHistory(`source:${s.id}`, rate, 60, stamp);
  const stats = s.slot_stats;
  const lag = stats?.lag_bytes ?? null;
  return (
    <Card
      actions={
        s.managed_by === "yaml" ? <Badge>managed by YAML</Badge> : undefined
      }
      title={
        <Link
          className="underline-offset-2 hover:underline"
          params={{ source: s.id }}
          to="/sources/$source/schemas"
        >
          {s.id}
        </Link>
      }
    >
      <p className="text-muted mb-3 truncate text-sm" title={s.connection}>
        {s.connection} · slot {s.slot} · publication {s.publication}
      </p>
      {s.standbys === null ? null : <LeaderLine source={s} />}
      {s.backfill_throttle ? (
        <p className="mb-3 flex flex-wrap items-center gap-2 text-sm">
          <span className="text-muted">Backfill reads</span>
          <ThrottleBadge throttle={s.backfill_throttle} />
        </p>
      ) : null}
      {s.blocked ? (
        <div className="mb-3">
          <BlockedBanner blocked={s.blocked} what="Reading is held" />
        </div>
      ) : null}
      {stats ? (
        <StatGroup>
          <Stat
            hint={
              <>
                {stats.active ? "active" : "inactive"}
                {stats.wal_status ? ` · ${stats.wal_status}` : ""}
              </>
            }
            label="Slot lag"
            value={lag === null ? null : formatBytes(lag)}
          />
          <Stat
            label="Changes read"
            trend={
              <Sparkline
                label={`${s.id} changes per second`}
                values={history}
              />
            }
            value={rate === null ? null : <Rate value={rate} />}
          />
        </StatGroup>
      ) : (
        <p className="text-muted text-sm">
          <Badge tone="lagging">no reader running</Badge>
          <span className="ml-2">
            No reader has sampled this source's slot yet.
          </span>
        </p>
      )}
    </Card>
  );
}
