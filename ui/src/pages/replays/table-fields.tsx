import { useQuery } from "@tanstack/react-query";
import { X } from "lucide-react";
import type { ChangeEvent, KeyboardEvent } from "react";
import { useCallback, useState } from "react";
import { api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { Button } from "../../components/ui/button";
import { FIELD, HINT, LABEL } from "./fields";
import type { Form, KeyRow } from "./request";
import { hasKeys } from "./request";

type Version = components["schemas"]["SchemaVersionView"];
type Column = components["schemas"]["ColumnView"];
type Update = (patch: Partial<Form>) => void;

const TABLE_NAME = /^[^\s.]+\.[^\s.]+$/u;
const POSITION = /[/:]/u;

/** A source position such as `0/16B3748:0` as numbers, which order as the positions do. */
const positionParts = (position: string) =>
  position.split(POSITION).map((part) => BigInt(`0x${part || "0"}`));

/** Whether `a` is a later version than `b`, as the API picks a table's latest schema. */
function later(a: Version, b: Version): boolean {
  const x = positionParts(a.last_position);
  const y = positionParts(b.last_position);
  const at = x.findIndex((part, i) => part !== y[i]);
  return at === -1 ? a.version > b.version : (x[at] ?? 0n) > (y[at] ?? 0n);
}

function keyColumnsOf(versions: Version[], table: string): Column[] {
  let latest: Version | undefined;
  for (const v of versions) {
    if (
      `${v.namespace}.${v.table}` === table &&
      (!latest || later(v, latest))
    ) {
      latest = v;
    }
  }
  return latest?.columns.filter((c) => c.primary_key) ?? [];
}

/** How a value of a type that is not written as Postgres prints it has to be typed. */
const TYPE_HINT: Record<string, string> = {
  bytea: "base64",
  date: "days since 1970-01-01",
  time: "microseconds since midnight",
  timestamp: "microseconds since 1970-01-01",
  timestamptz: "microseconds since 1970-01-01 UTC",
};

/** What the form knows of the key table: its columns, and whether it is still reading them. */
export interface KeyColumns {
  /** `null` when keys can only be typed as JSON. */
  columns: Column[] | null;
  /** Every `schema.table` the source has shown a change of. */
  known: string[];
  loading: boolean;
}

export function useKeyColumns(source: string, form: Form): KeyColumns {
  const schemas = useQuery({
    queryKey: ["replay-schemas", source],
    queryFn: async () =>
      unwrap(
        await api.GET("/api/v1/sources/{source}/schemas", {
          params: { path: { source } },
        })
      ),
    enabled: source !== "",
  });
  const versions = schemas.data ?? [];
  const known = [...new Set(versions.map((v) => `${v.namespace}.${v.table}`))];
  const found =
    form.tables.length === 1
      ? keyColumnsOf(versions, form.tables[0] ?? "")
      : [];
  // A `timetz` value is an object, which only JSON can say.
  const usable =
    found.length > 0 && !found.some((c) => c.type_name === "timetz");
  return {
    columns: usable ? found : null,
    loading: schemas.isLoading,
    known,
  };
}

/** Optional tables, as `schema.table`. */
export function TableFields({
  idBase,
  form,
  known,
  update,
}: {
  idBase: string;
  form: Form;
  known: string[];
  update: Update;
}) {
  const [problem, setProblem] = useState<string | null>(null);
  const { tables, keyTable, tableDraft: draft } = form;
  const add = useCallback(() => {
    const name = draft.trim();
    if (name === "") {
      return;
    }
    if (!TABLE_NAME.test(name)) {
      setProblem(`"${name}" needs a schema: write it as schema.table.`);
      return;
    }
    if (tables.includes(name)) {
      setProblem(`${name} is already in the list.`);
      return;
    }
    setProblem(null);
    update({ tables: [...tables, name], tableDraft: "" });
  }, [draft, tables, update]);
  const type = useCallback(
    (event: ChangeEvent<HTMLInputElement>) => {
      update({ tableDraft: event.target.value });
      setProblem(null);
    },
    [update]
  );
  const press = useCallback(
    (event: KeyboardEvent) => {
      if (event.key === "Enter") {
        event.preventDefault();
        add();
      }
    },
    [add]
  );
  const remove = useCallback(
    (name: string) =>
      update({
        tables: tables.filter((t) => t !== name),
        // Keys belong to their table.
        ...(name === keyTable
          ? { keyRows: [{ id: 0, values: {} }], keyJson: "", keyTable: "" }
          : {}),
      }),
    [tables, keyTable, update]
  );
  return (
    <div className="flex flex-col gap-1">
      <label className={LABEL} htmlFor={`${idBase}-table`}>
        Table
      </label>
      <div className="flex gap-2">
        <input
          aria-describedby={`${idBase}-table-hint`}
          aria-invalid={problem ? true : undefined}
          autoCapitalize="off"
          autoComplete="off"
          className={`${FIELD} flex-1 font-mono`}
          id={`${idBase}-table`}
          list={`${idBase}-tables`}
          onChange={type}
          onKeyDown={press}
          placeholder="public.orders"
          spellCheck={false}
          value={draft}
        />
        <Button onClick={add}>Add table</Button>
      </div>
      <datalist id={`${idBase}-tables`}>
        {known
          .filter((name) => !tables.includes(name))
          .map((name) => (
            <option key={name} value={name} />
          ))}
      </datalist>
      {problem ? (
        <p className="text-failing text-sm" role="alert">
          {problem}
        </p>
      ) : null}
      <p className={HINT} id={`${idBase}-table-hint`}>
        Optional. With no table in the list, every table the pipeline selects is
        replayed.
      </p>
      {tables.length > 0 ? (
        <ul className="flex flex-wrap gap-1.5 pt-1">
          {tables.map((name) => (
            <Chip key={name} name={name} onRemove={remove} />
          ))}
        </ul>
      ) : null}
    </div>
  );
}

function Chip({
  name,
  onRemove,
}: {
  name: string;
  onRemove: (name: string) => void;
}) {
  const remove = useCallback(() => onRemove(name), [onRemove, name]);
  return (
    <li className="bg-sunken border-line inline-flex items-center gap-1 rounded-sm border py-0.5 pr-0.5 pl-2 font-mono text-sm">
      {name}
      <button
        aria-label={`Remove ${name}`}
        className="hover:bg-hover inline-flex size-5 items-center justify-center rounded-sm"
        onClick={remove}
        type="button"
      >
        <X aria-hidden="true" className="size-3" />
      </button>
    </li>
  );
}

/** Keys of the one table: a field per key column, or JSON. */
export function KeyFields({
  idBase,
  form,
  keys,
  update,
}: {
  idBase: string;
  form: Form;
  keys: KeyColumns;
  update: Update;
}) {
  const { keyRows, tables } = form;
  const table = tables[0] ?? "";
  const json = form.asJson || keys.columns === null;
  const change = useCallback(
    (id: number, column: string, value: string) =>
      update({
        keyTable: table,
        keyRows: keyRows.map((r) =>
          r.id === id ? { ...r, values: { ...r.values, [column]: value } } : r
        ),
      }),
    [keyRows, table, update]
  );
  const add = useCallback(
    () =>
      update({
        keyRows: [
          ...keyRows,
          { id: Math.max(0, ...keyRows.map((r) => r.id)) + 1, values: {} },
        ],
      }),
    [keyRows, update]
  );
  const typeJson = useCallback(
    (event: ChangeEvent<HTMLTextAreaElement>) =>
      update({ keyTable: table, keyJson: event.target.value }),
    [table, update]
  );
  const toggle = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      update({
        asJson: event.target.checked,
        ...(event.target.checked ? {} : { keyJson: "" }),
      }),
    [update]
  );

  if (tables.length !== 1) {
    return (
      <p className={HINT}>
        {hasKeys(form)
          ? "Keys are filled in, but they need exactly one table in the list."
          : "To select changes by key, add exactly one table."}
      </p>
    );
  }
  if (keys.loading) {
    return <p className={HINT}>Reading the key columns of {table}…</p>;
  }
  return (
    <fieldset className="flex flex-col gap-2">
      <legend className={`${LABEL} mb-1`}>Keys of {table} (optional)</legend>
      {keys.columns ? (
        <label className="flex items-center gap-2 text-sm">
          <input checked={form.asJson} onChange={toggle} type="checkbox" />
          Enter keys as JSON
        </label>
      ) : null}
      {json ? (
        <div className="flex flex-col gap-1">
          <label className={LABEL} htmlFor={`${idBase}-keys`}>
            Keys (JSON)
          </label>
          <textarea
            aria-describedby={`${idBase}-keys-hint`}
            autoCapitalize="off"
            autoComplete="off"
            className="border-line-strong bg-surface min-h-16 rounded-md border px-2 py-1.5 font-mono text-sm"
            id={`${idBase}-keys`}
            onChange={typeJson}
            placeholder='[{"id": 42}]'
            spellCheck={false}
            value={form.keyJson}
          />
          <p className={HINT} id={`${idBase}-keys-hint`}>
            An array of objects, each with every key column. Numbers are sent as
            you type them.
          </p>
        </div>
      ) : (
        <>
          {keyRows.map((row, i) => (
            <KeyInputs
              columns={keys.columns ?? []}
              index={i}
              key={row.id}
              onChange={change}
              row={row}
            />
          ))}
          <div>
            <Button onClick={add} size="sm">
              Add key
            </Button>
          </div>
        </>
      )}
    </fieldset>
  );
}

function KeyInputs({
  columns,
  index,
  row,
  onChange,
}: {
  columns: Column[];
  index: number;
  row: KeyRow;
  onChange: (id: number, column: string, value: string) => void;
}) {
  const type = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      onChange(row.id, event.target.name, event.target.value),
    [onChange, row.id]
  );
  return (
    <div className="flex flex-wrap items-end gap-2">
      {columns.map((c) => (
        <label
          className="flex min-w-0 flex-1 basis-32 flex-col gap-1"
          key={c.name}
        >
          <span className={HINT}>
            {c.name} ({TYPE_HINT[c.type_name] ?? c.type_name})
          </span>
          <input
            aria-label={`Key ${index + 1} ${c.name}`}
            autoCapitalize="off"
            autoComplete="off"
            className={`${FIELD} w-full font-mono`}
            name={c.name}
            onChange={type}
            spellCheck={false}
            value={row.values[c.name] ?? ""}
          />
        </label>
      ))}
    </div>
  );
}
