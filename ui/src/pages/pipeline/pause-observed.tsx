import type { components } from "../../api/schema.gen";

type ObservedPause = components["schemas"]["ObservedPause"];

/** Which instances' workers have applied the pause (or the resume): the pause lands within a few seconds. */
export function PauseObserved({
  observed,
  requested,
}: {
  observed: ObservedPause[];
  requested: boolean;
}) {
  if (!requested || observed.length === 0) {
    return null;
  }
  return (
    <ul
      aria-label="Pause applied by instance"
      className="text-muted flex flex-wrap gap-x-4 gap-y-1 text-sm"
    >
      {observed.map((o) => (
        <li key={o.instance}>
          <span className="text-ink">{o.hostname}</span>{" "}
          {o.paused ? "paused" : "still delivering"}
        </li>
      ))}
    </ul>
  );
}
