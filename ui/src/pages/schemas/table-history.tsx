import type { components } from "../../api/schema.gen";
import { Card } from "../../components/ui/card";
import { ColumnDiffView, InitialColumns } from "./column-diff";
import { columnDiff } from "./diff";

type SchemaVersionView = components["schemas"]["SchemaVersionView"];

/** The versions of one table, newest first, each diffed against the version before it. */
export function TableHistory({
  name,
  versions,
}: {
  name: string;
  versions: SchemaVersionView[];
}) {
  const ascending = [...versions].sort((a, b) => a.version - b.version);
  const newestFirst = [...ascending].reverse();
  return (
    <Card title={name}>
      <div className="flex flex-col gap-4">
        {newestFirst.map((v) => {
          const prev = ascending[ascending.indexOf(v) - 1];
          return (
            <article
              className="border-line flex flex-col gap-2 border-b pb-4 last:border-b-0 last:pb-0"
              key={v.version}
            >
              <div className="flex flex-wrap items-baseline gap-x-3">
                <h3 className="text-base font-semibold">Version {v.version}</h3>
                <span className="text-muted text-xs">
                  first seen at{" "}
                  <code className="font-mono">{v.first_position}</code>
                  {v.last_position === v.first_position ? null : (
                    <>
                      , last at{" "}
                      <code className="font-mono">{v.last_position}</code>
                    </>
                  )}
                </span>
              </div>
              {prev ? (
                <ColumnDiffView diff={columnDiff(prev.columns, v.columns)} />
              ) : (
                <InitialColumns columns={v.columns} />
              )}
            </article>
          );
        })}
      </div>
    </Card>
  );
}
