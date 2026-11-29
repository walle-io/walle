import { ArrowRight, Minus, Pencil, Plus } from "lucide-react";
import type { ReactNode } from "react";
import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import type { ColumnDiff } from "./diff";

type ColumnView = components["schemas"]["ColumnView"];

/** A column's type with its flags spelled out, never colour alone. */
function Shape({ column }: { column: ColumnView }) {
  return (
    <>
      <code className="text-muted font-mono text-sm">{column.type_name}</code>
      <span className="text-muted text-xs">
        {column.nullable ? "nullable" : "not null"}
        {column.primary_key ? " · key" : ""}
      </span>
    </>
  );
}

function Group({
  label,
  tone,
  icon,
  children,
}: {
  label: string;
  tone: "healthy" | "failing" | "lagging";
  icon: ReactNode;
  children: ReactNode;
}) {
  return (
    <div className="flex flex-col gap-1">
      <Badge className="w-fit" tone={tone}>
        {icon}
        {label}
      </Badge>
      <ul className="flex flex-col gap-1 pl-1">{children}</ul>
    </div>
  );
}

const ROW = "flex flex-wrap items-baseline gap-x-2 text-sm";
const ICON = { "aria-hidden": true, className: "size-3", strokeWidth: 2.25 };

/** The added, removed and changed columns of one version against the one before it. */
export function ColumnDiffView({ diff }: { diff: ColumnDiff }) {
  if (diff.added.length + diff.removed.length + diff.changed.length === 0) {
    return <p className="text-muted text-sm">No column changes.</p>;
  }
  return (
    <div className="flex flex-col gap-3">
      {diff.added.length > 0 ? (
        <Group icon={<Plus {...ICON} />} label="Added" tone="healthy">
          {diff.added.map((c) => (
            <li className={ROW} key={c.name}>
              <code className="font-mono font-medium">{c.name}</code>
              <Shape column={c} />
            </li>
          ))}
        </Group>
      ) : null}
      {diff.removed.length > 0 ? (
        <Group icon={<Minus {...ICON} />} label="Removed" tone="failing">
          {diff.removed.map((c) => (
            <li className={ROW} key={c.name}>
              <code className="font-mono font-medium line-through">
                {c.name}
              </code>
              <Shape column={c} />
            </li>
          ))}
        </Group>
      ) : null}
      {diff.changed.length > 0 ? (
        <Group icon={<Pencil {...ICON} />} label="Changed" tone="lagging">
          {diff.changed.map((c) => (
            <li className={ROW} key={c.name}>
              <code className="font-mono font-medium">{c.name}</code>
              <Shape column={c.from} />
              <ArrowRight aria-label="becomes" className="size-3" role="img" />
              <Shape column={c.to} />
            </li>
          ))}
        </Group>
      ) : null}
    </div>
  );
}

/** The columns of a first version: all of them are new. */
export function InitialColumns({ columns }: { columns: ColumnView[] }) {
  return (
    <ul className="flex flex-col gap-1 pl-1">
      {columns.map((c) => (
        <li className={ROW} key={c.name}>
          <code className="font-mono font-medium">{c.name}</code>
          <Shape column={c} />
        </li>
      ))}
    </ul>
  );
}
