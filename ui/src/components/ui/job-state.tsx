import type { components } from "../../api/schema.gen";
import type { Status } from "./badge";
import { StatusBadge } from "./badge";

/** Where a backfill or a replay is in its life. */
type JobState =
  | components["schemas"]["BackfillState"]
  | components["schemas"]["ReplayState"];

const STATE_STATUS: Record<JobState, Status> = {
  pending: "paused",
  running: "healthy",
  completed: "healthy",
  cancelled: "paused",
  failed: "failing",
};

export function JobStateBadge({ state }: { state: JobState }) {
  return <StatusBadge label={state} status={STATE_STATUS[state]} />;
}
