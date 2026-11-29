import type { LucideIcon } from "lucide-react";
import type { ReactNode } from "react";
import { cn } from "../../lib/cn";

/** What an empty list means and what to do about it: teach, do not just say "nothing here". */
export function EmptyState({
  icon: Icon,
  title,
  children,
  action,
  className,
}: {
  icon?: LucideIcon;
  title: ReactNode;
  /** One or two sentences on why it is empty and how it fills. */
  children?: ReactNode;
  action?: ReactNode;
  className?: string;
}) {
  return (
    <div
      className={cn(
        "border-line flex flex-col items-start gap-2 rounded-lg border border-dashed px-5 py-6",
        className
      )}
    >
      {Icon ? (
        <Icon
          aria-hidden="true"
          className="text-faint size-5"
          strokeWidth={1.75}
        />
      ) : null}
      <h3 className="text-base font-semibold">{title}</h3>
      {children ? (
        <div className="text-muted max-w-prose text-sm">{children}</div>
      ) : null}
      {action ? <div className="mt-1">{action}</div> : null}
    </div>
  );
}
