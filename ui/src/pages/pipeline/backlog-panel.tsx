import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import { Card } from "../../components/ui/card";
import {
  formatBytes,
  formatDuration,
  formatNumber,
} from "../../components/ui/format";
import { cn } from "../../lib/cn";

type BacklogView = components["schemas"]["BacklogView"];
type LimitsView = components["schemas"]["LimitsView"];

const STATE: Record<
  BacklogView["state"],
  { label: string; tone: "healthy" | "failing" | "lagging" }
> = {
  ok: { label: "under its limits", tone: "healthy" },
  blocking: { label: "blocking its source", tone: "failing" },
  discarding: { label: "discarding the oldest", tone: "lagging" },
};

/** The limits as one line, e.g. `10 GiB, 1,000 messages, 1 h; at a limit: block`. */
export function describeLimits(limits: LimitsView): string {
  const set = [
    limits.max_bytes === null ? null : formatBytes(limits.max_bytes),
    limits.max_messages === null
      ? null
      : `${formatNumber(limits.max_messages)} messages`,
    limits.max_age_secs === null ? null : formatDuration(limits.max_age_secs),
  ].filter((part) => part !== null);
  return set.length === 0
    ? "no limit"
    : `${set.join(", ")}; at a limit: ${limits.discard === "old" ? "discard the oldest" : "block"}`;
}

function UsageBar({
  label,
  used,
  limit,
  show,
}: {
  label: string;
  used: number;
  limit: number | null;
  show: (value: number) => string;
}) {
  if (limit === null) {
    return (
      <div className="flex items-baseline justify-between gap-3 text-sm">
        <span className="text-muted">{label}</span>
        <span>
          <span className="num">{show(used)}</span>{" "}
          <span className="text-faint">no limit</span>
        </span>
      </div>
    );
  }
  const ratio = limit === 0 ? 1 : used / limit;
  const percent = Math.min(100, Math.round(ratio * 100));
  let fill =
    "[&::-webkit-progress-value]:bg-healthy [&::-moz-progress-bar]:bg-healthy";
  if (ratio >= 1) {
    fill =
      "[&::-webkit-progress-value]:bg-failing [&::-moz-progress-bar]:bg-failing";
  } else if (ratio >= 0.8) {
    fill =
      "[&::-webkit-progress-value]:bg-lagging [&::-moz-progress-bar]:bg-lagging";
  }
  return (
    <div className="flex flex-col gap-1">
      <div className="flex items-baseline justify-between gap-3 text-sm">
        <span className="text-muted">{label}</span>
        <span className="num">
          {show(used)} of {show(limit)} ({percent}%)
        </span>
      </div>
      <progress
        aria-label={`${label} used`}
        className={cn(
          "bg-sunken [&::-webkit-progress-bar]:bg-sunken h-2 w-full appearance-none overflow-hidden rounded-full [&::-moz-progress-bar]:rounded-full [&::-webkit-progress-value]:rounded-full",
          fill
        )}
        max={100}
        value={percent}
      />
    </div>
  );
}

/** How much of the log a pipeline has not consumed, against the limits that bound it. */
export function BacklogPanel({ backlog }: { backlog: BacklogView }) {
  const { limits } = backlog;
  const state = STATE[backlog.state];
  return (
    <Card
      actions={<Badge tone={state.tone}>{state.label}</Badge>}
      title="Backlog"
    >
      <div className="flex flex-col gap-3">
        <UsageBar
          label="Messages"
          limit={limits.max_messages}
          show={formatNumber}
          used={backlog.changes}
        />
        <UsageBar
          label="Size"
          limit={limits.max_bytes}
          show={formatBytes}
          used={backlog.bytes}
        />
        <UsageBar
          label="Oldest"
          limit={limits.max_age_secs}
          show={formatDuration}
          used={backlog.oldest_age_secs ?? 0}
        />
        <p className="text-muted text-sm">
          Policy:{" "}
          {limits.discard === "old"
            ? "discard the oldest changes at a limit"
            : "block its source at a limit"}
          .
          {backlog.discarded > 0
            ? ` ${formatNumber(backlog.discarded)} entries discarded so far.`
            : ""}
        </p>
        {backlog.shared_changes > 0 ? (
          <p className="text-muted text-sm">
            {formatNumber(backlog.shared_changes)} of these changes were written
            before log namespaces: they drain as the pipeline reads them and
            never hold its source.
          </p>
        ) : null}
      </div>
    </Card>
  );
}
