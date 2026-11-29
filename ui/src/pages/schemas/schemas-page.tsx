import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { Columns3 } from "lucide-react";
import type { ChangeEvent } from "react";
import { useCallback, useMemo } from "react";
import { api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { EmptyState } from "../../components/ui/empty-state";
import { Skeleton } from "../../components/ui/skeleton";
import { TableHistory } from "./table-history";

type SchemaVersionView = components["schemas"]["SchemaVersionView"];

const FIELD =
  "border-line-strong bg-surface h-8 rounded-md border px-2 text-base";

/** The schema versions of every table of a source; `?table=schema.table` narrows to one. */
export function SchemasPage({
  source,
  table,
}: {
  source: string;
  table?: string;
}) {
  const navigate = useNavigate();
  const q = useQuery({
    queryKey: ["schemas", source],
    queryFn: async () =>
      unwrap(
        await api.GET("/api/v1/sources/{source}/schemas", {
          params: { path: { source } },
        })
      ),
  });

  const tables = useMemo(() => {
    const out = new Map<string, SchemaVersionView[]>();
    for (const v of q.data ?? []) {
      const key = `${v.namespace}.${v.table}`;
      out.set(key, [...(out.get(key) ?? []), v]);
    }
    return out;
  }, [q.data]);

  const pick = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      navigate({
        to: "/sources/$source/schemas",
        params: { source },
        search: event.target.value ? { table: event.target.value } : {},
      }),
    [navigate, source]
  );

  const shown = [...tables].filter(([name]) => !table || name === table);

  let body = (
    <div aria-busy="true" className="flex flex-col gap-2">
      <Skeleton className="h-24" />
      <Skeleton className="h-24" />
    </div>
  );
  if (q.data) {
    body =
      shown.length === 0 ? (
        <EmptyState icon={Columns3} title="No schema versions">
          {table
            ? `No version of ${table} has been seen on ${source}.`
            : `No table of ${source} has been seen yet. A version is recorded when its first change is read.`}
        </EmptyState>
      ) : (
        <div className="flex flex-col gap-4">
          {shown.map(([name, versions]) => (
            <TableHistory key={name} name={name} versions={versions} />
          ))}
        </div>
      );
  } else if (q.isError) {
    body = (
      <p className="text-failing text-sm" role="alert">
        Could not load the schema history of {source}.
      </p>
    );
  }

  return (
    <div className="flex flex-col gap-4">
      <h1 className="text-2xl font-semibold">Schemas of {source}</h1>
      <p className="text-muted max-w-prose text-sm">
        Every version of each table's columns, newest first. Each version shows
        what changed from the one before it.
      </p>
      <div className="flex flex-col gap-1">
        <label className="text-muted text-sm" htmlFor="schemas-table">
          Table
        </label>
        <select
          className={`${FIELD} w-fit max-w-full`}
          id="schemas-table"
          onChange={pick}
          value={table ?? ""}
        >
          <option value="">All</option>
          {table && !tables.has(table) ? (
            <option value={table}>{table}</option>
          ) : null}
          {[...tables.keys()].map((name) => (
            <option key={name} value={name}>
              {name}
            </option>
          ))}
        </select>
      </div>
      {body}
    </div>
  );
}
