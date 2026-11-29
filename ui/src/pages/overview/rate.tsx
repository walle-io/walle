import { formatNumber } from "../../components/ui/format";

/** A rate in changes per second; `null` (not yet known) is an em dash, never 0. */
export function Rate({ value }: { value: number | null }) {
  if (value === null) {
    return (
      <>
        <span aria-hidden="true" className="text-faint">
          —
        </span>
        <span className="sr-only">not known yet</span>
      </>
    );
  }
  return <>{formatNumber(value)}/s</>;
}
