import type { ReactNode } from "react";
import { useId } from "react";
import { cn } from "../../lib/cn";

/**
 * A panel: a hairline-ruled surface with an optional title row. Never nest cards; use
 * sections inside one instead.
 */
export function Card({
  title,
  actions,
  className,
  bodyClassName,
  children,
}: {
  title?: ReactNode;
  /** Controls on the right of the title row. */
  actions?: ReactNode;
  className?: string;
  bodyClassName?: string;
  children: ReactNode;
}) {
  const titleId = useId();
  return (
    <section
      aria-labelledby={title ? titleId : undefined}
      className={cn("border-line bg-surface rounded-lg border", className)}
    >
      {title || actions ? (
        <header className="border-line flex min-h-11 items-center gap-3 border-b px-4 py-2">
          {title ? (
            <h2
              className="min-w-0 flex-1 truncate text-base font-semibold"
              id={titleId}
            >
              {title}
            </h2>
          ) : null}
          {actions ? (
            <div className="ml-auto flex items-center gap-2">{actions}</div>
          ) : null}
        </header>
      ) : null}
      <div className={cn("p-4", bodyClassName)}>{children}</div>
    </section>
  );
}
