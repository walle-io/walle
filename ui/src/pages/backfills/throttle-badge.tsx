import type { components } from "../../api/schema.gen";
import type { Status } from "../../components/ui/badge";
import { StatusBadge } from "../../components/ui/badge";

type Throttle = components["schemas"]["BackfillThrottleView"];
type ThrottleState = components["schemas"]["BackfillThrottleState"];

const SHOWN: Record<ThrottleState, { status: Status; label: string }> = {
  running: { status: "healthy", label: "Running" },
  throttled: { status: "lagging", label: "Throttled" },
  paused: { status: "paused", label: "Paused" },
};

/**
 * How a source's backfill reads are throttled: the state, the signals behind a throttle or a
 * pause (`slot_lag`, `log_blocked`, ...), and how many reads may run at once of the most the
 * source allows.
 */
export function ThrottleBadge({ throttle }: { throttle: Throttle }) {
  const { status, label } = SHOWN[throttle.state];
  return (
    <span className="inline-flex flex-wrap items-center gap-x-2 gap-y-1">
      <StatusBadge label={label} status={status} />
      {throttle.reasons.length > 0 ? (
        <span className="text-muted text-xs">
          {throttle.reasons.join(", ")}
        </span>
      ) : null}
      <span className="text-faint text-xs">
        {throttle.limit} of {throttle.max} reads
      </span>
    </span>
  );
}
