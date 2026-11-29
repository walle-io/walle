import type { ComponentProps } from "react";
import { cn } from "../../lib/cn";

/**
 * A dense data table. Under `md` it becomes stacked cards (app.css `.data-table`), each cell
 * showing its column through `label`, so give every `Td` the column name.
 */
export function Table({ className, ...props }: ComponentProps<"table">) {
  return (
    <div className="w-full overflow-x-auto">
      <table
        className={cn(
          "data-table w-full border-collapse text-left text-base",
          className
        )}
        {...props}
      />
    </div>
  );
}

export function THead({ className, ...props }: ComponentProps<"thead">) {
  return <thead className={cn("bg-sunken", className)} {...props} />;
}

export function TBody(props: ComponentProps<"tbody">) {
  return <tbody {...props} />;
}

export function Tr({ className, ...props }: ComponentProps<"tr">) {
  return (
    <tr
      className={cn(
        "border-line hover:bg-sunken/60 border-b last:border-b-0",
        className
      )}
      {...props}
    />
  );
}

export function Th({ className, ...props }: ComponentProps<"th">) {
  return (
    <th
      className={cn(
        "border-line text-muted h-8 border-b px-3 text-sm font-medium whitespace-nowrap",
        className
      )}
      scope="col"
      {...props}
    />
  );
}

export function Td({
  className,
  label,
  numeric = false,
  children,
  ...props
}: ComponentProps<"td"> & {
  /** The column name, shown beside the value in the stacked layout. */
  label?: string;
  /** Right-aligned tabular numerals. */
  numeric?: boolean;
}) {
  return (
    <td
      className={cn(
        "px-3 py-1.5 align-middle md:h-9",
        numeric && "num text-right",
        className
      )}
      data-label={label}
      {...props}
    >
      {/* One box for the value, so the stacked layout can place it beside the label. */}
      <div className="cell-value">{children}</div>
    </td>
  );
}
