import { Link } from "@tanstack/react-router";
import type { components } from "../../api/schema.gen";
import { Badge, pipelineStatus, StatusBadge } from "../../components/ui/badge";
import { formatNumber } from "../../components/ui/format";
import { Sparkline } from "../../components/ui/sparkline";
import { Td, Tr } from "../../components/ui/table";
import { Rate } from "./rate";
import { useRateHistory } from "./use-rate-history";

type PipelineStatus = components["schemas"]["PipelineStatus"];

/** One pipeline: state, lag, delivered/s with its history, and what is parked. */
export function PipelineRow({
  pipeline: p,
  stamp,
}: {
  pipeline: PipelineStatus;
  /** The poll that produced `p` (`dataUpdatedAt`), so each poll adds one rate sample. */
  stamp?: number;
}) {
  const delivered = p.rates.delivered_per_sec;
  const history = useRateHistory(`pipeline:${p.id}`, delivered, 60, stamp);
  const paused = p.state === "paused";
  const { retrying, dead } = p.parked;
  return (
    <Tr>
      <Td label="Pipeline">
        <Link
          className="text-ink font-medium underline-offset-2 hover:underline"
          params={{ pipeline: p.id }}
          search={{}}
          to="/pipelines/$pipeline"
        >
          {p.id}
        </Link>
        <span className="text-faint ml-2 text-xs">{p.source}</span>
      </Td>
      <Td label="State">
        <StatusBadge label={p.state} status={pipelineStatus(p.state)} />
      </Td>
      <Td label={paused ? "Backlog" : "Lag"} numeric>
        {formatNumber(p.lag.changes)}
        <span className="text-muted ml-1 font-sans text-sm">
          {paused ? "backlog" : "changes"}
        </span>
      </Td>
      <Td label="Delivered" numeric>
        <Rate value={delivered} />
      </Td>
      <Td label="History">
        <Sparkline label={`${p.id} delivered per second`} values={history} />
      </Td>
      <Td label="Parked">
        {retrying.messages === 0 && dead.messages === 0 ? (
          <span className="text-faint">none</span>
        ) : (
          <span className="flex flex-wrap gap-1">
            <Badge tone={retrying.messages > 0 ? "lagging" : "neutral"}>
              {formatNumber(retrying.messages)} retrying
            </Badge>
            <Badge tone={dead.messages > 0 ? "failing" : "neutral"}>
              {formatNumber(dead.messages)} dead
            </Badge>
          </span>
        )}
      </Td>
    </Tr>
  );
}
