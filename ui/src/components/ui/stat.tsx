import type { ReactNode } from "react";
import { cn } from "../../lib/cn";
import type { Status } from "./badge";
import { StatusMark } from "./badge";

/**
 * One labelled reading: a value with its unit, an optional status mark and a trend (a
 * `Sparkline`). Compact by design; rows of these read like an instrument strip.
 */
export function Stat({
  label,
  value,
  unit,
  status,
  hint,
  trend,
  className,
}: {
  label: ReactNode;
  /** The reading; `null` shows an em dash for "not known yet". */
  value: ReactNode | null;
  unit?: string;
  status?: Status;
  /** One short line under the value, e.g. "over the last 60 s". */
  hint?: ReactNode;
  trend?: ReactNode;
  className?: string;
}) {
  return (
    <div className={cn("flex min-w-0 flex-col gap-1", className)}>
      <dt className="text-muted flex items-center gap-1.5 text-sm">
        {status ? <StatusMark status={status} /> : null}
        {label}
      </dt>
      <dd className="flex items-end justify-between gap-3">
        <span className="num text-ink truncate text-xl font-medium">
          {value ?? <span className="text-faint">—</span>}
          {unit && value !== null ? (
            <span className="text-muted ml-1 font-sans text-sm font-normal">
              {unit}
            </span>
          ) : null}
        </span>
        {trend}
      </dd>
      {hint ? <dd className="text-faint text-xs">{hint}</dd> : null}
    </div>
  );
}

/** Lays out `Stat`s as one description list. */
export function StatGroup({
  className,
  children,
}: {
  className?: string;
  children: ReactNode;
}) {
  return (
    <dl
      className={cn(
        "grid grid-cols-[repeat(auto-fit,minmax(9rem,1fr))] gap-x-6 gap-y-4",
        className
      )}
    >
      {children}
    </dl>
  );
}
