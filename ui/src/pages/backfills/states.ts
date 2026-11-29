export type BackfillStateFilter =
  | "pending"
  | "running"
  | "completed"
  | "cancelled"
  | "failed";

/** The states `?state=` of the backfills page accepts, in life order. */
export const BACKFILL_STATES: readonly BackfillStateFilter[] = [
  "pending",
  "running",
  "completed",
  "cancelled",
  "failed",
];
