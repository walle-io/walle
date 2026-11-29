import type { ReactNode } from "react";

/** A page heading and one line, for routes whose page a later task builds. */
export function Placeholder({
  title,
  children,
}: {
  title: ReactNode;
  children: ReactNode;
}) {
  return (
    <div className="flex flex-col gap-1">
      <h1 className="text-2xl font-semibold">{title}</h1>
      <p className="text-muted">{children}</p>
    </div>
  );
}
