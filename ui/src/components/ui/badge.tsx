import type { ReactNode } from "react";
import type { components } from "../../api/schema.gen";
import { cn } from "../../lib/cn";

export type Tone =
  | "neutral"
  | "accent"
  | "healthy"
  | "lagging"
  | "paused"
  | "failing";

const TONE: Record<Tone, string> = {
  neutral: "bg-sunken text-muted border-line",
  accent: "bg-accent-soft text-accent border-transparent",
  healthy: "bg-healthy-soft text-healthy border-transparent",
  lagging: "bg-lagging-soft text-lagging border-transparent",
  paused: "bg-paused-soft text-paused border-transparent",
  failing: "bg-failing-soft text-failing border-transparent",
};

/** A small label. Status is never colour alone: pair it with a word (and `StatusMark`). */
export function Badge({
  tone = "neutral",
  className,
  children,
}: {
  tone?: Tone;
  className?: string;
  children: ReactNode;
}) {
  return (
    <span
      className={cn(
        "inline-flex h-5 items-center gap-1 rounded-sm border px-1.5 text-xs font-medium whitespace-nowrap",
        TONE[tone],
        className
      )}
    >
      {children}
    </span>
  );
}

export type Status = "healthy" | "lagging" | "paused" | "failing";

/** The shape of a status, so it reads without colour: dot, half dot, bars, cross. */
export function StatusMark({
  status,
  className,
}: {
  status: Status;
  className?: string;
}) {
  const color = {
    healthy: "text-healthy",
    lagging: "text-lagging",
    paused: "text-paused",
    failing: "text-failing",
  }[status];
  return (
    <svg
      aria-hidden="true"
      className={cn("size-2.5 shrink-0", color, className)}
      fill="currentColor"
      viewBox="0 0 10 10"
    >
      {status === "healthy" ? <circle cx="5" cy="5" r="4" /> : null}
      {status === "lagging" ? (
        <>
          <circle
            cx="5"
            cy="5"
            fill="none"
            r="3.4"
            stroke="currentColor"
            strokeWidth="1.4"
          />
          <path d="M5 1.6a3.4 3.4 0 0 1 0 6.8z" />
        </>
      ) : null}
      {status === "paused" ? (
        <>
          <rect height="8" rx="0.6" width="2.6" x="1.5" y="1" />
          <rect height="8" rx="0.6" width="2.6" x="5.9" y="1" />
        </>
      ) : null}
      {status === "failing" ? (
        <g
          fill="none"
          stroke="currentColor"
          strokeLinecap="round"
          strokeWidth="1.3"
        >
          <path d="M3.2 0.9h3.6l2.3 2.3v3.6L6.8 9.1H3.2L0.9 6.8V3.2z" />
          <path d="M3.6 3.6l2.8 2.8M6.4 3.6L3.6 6.4" />
        </g>
      ) : null}
    </svg>
  );
}

const PIPELINE_STATUS: Record<components["schemas"]["PipelineState"], Status> =
  {
    running: "healthy",
    degraded: "lagging",
    paused: "paused",
    stopped: "failing",
  };

/** The status a pipeline state shows as. */
export function pipelineStatus(
  state: components["schemas"]["PipelineState"]
): Status {
  return PIPELINE_STATUS[state];
}

/** A status badge: mark plus word. `label` defaults to the status name. */
export function StatusBadge({
  status,
  label,
}: {
  status: Status;
  label?: string;
}) {
  return (
    <Badge tone={status}>
      <StatusMark status={status} />
      {label ?? status}
    </Badge>
  );
}
