import { cn } from "../../lib/cn";
import { formatNumber } from "./format";

const W = 100;
const H = 24;
const PAD = 2;

/** SVG polyline points for `values`, scaled into the box (a flat series sits mid-height). */
export function sparklinePoints(values: number[]): string {
  if (values.length === 0) {
    return "";
  }
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min;
  const step = values.length > 1 ? W / (values.length - 1) : 0;
  return values
    .map((v, i) => {
      const y =
        span === 0 ? H / 2 : H - PAD - ((v - min) / span) * (H - 2 * PAD);
      return `${(i * step).toFixed(2)},${y.toFixed(2)}`;
    })
    .join(" ");
}

/**
 * The rate history this page has seen (D20), as a line. The label names the series and its
 * last value, so the picture is not the only carrier of the number.
 */
export function Sparkline({
  values,
  label,
  className,
}: {
  values: number[];
  label: string;
  className?: string;
}) {
  const last = values.at(-1);
  const name =
    last === undefined
      ? `${label}: no data yet`
      : `${label}: ${formatNumber(last)}`;
  return (
    <svg
      aria-label={name}
      className={cn("text-accent h-6 w-24 overflow-visible", className)}
      preserveAspectRatio="none"
      role="img"
      viewBox={`0 0 ${W} ${H}`}
    >
      <line
        className="text-line"
        stroke="currentColor"
        strokeDasharray={values.length < 2 ? "3 3" : undefined}
        vectorEffect="non-scaling-stroke"
        x1="0"
        x2={W}
        y1={H - 0.5}
        y2={H - 0.5}
      />
      {values.length >= 2 ? (
        <polyline
          fill="none"
          points={sparklinePoints(values)}
          stroke="currentColor"
          strokeLinejoin="round"
          strokeWidth="1.5"
          vectorEffect="non-scaling-stroke"
        />
      ) : null}
    </svg>
  );
}
