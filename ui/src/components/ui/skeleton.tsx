import { cn } from "../../lib/cn";

/** A loading placeholder in the shape of what is coming. Wrap groups in `aria-busy`. */
export function Skeleton({ className }: { className?: string }) {
  return (
    <div
      aria-hidden="true"
      className={cn("animate-pulse-soft bg-hover rounded-md", className)}
    />
  );
}
