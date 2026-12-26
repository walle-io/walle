import { useQuery } from "@tanstack/react-query";
import type { ChangeEvent } from "react";
import { useCallback, useState } from "react";
import { api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { Button } from "../../components/ui/button";
import { TablePicker, tableProblem } from "../../components/ui/table-picker";
import { FIELD, HINT, LABEL } from "./fields";
import type { CurrentColumns, Form, KeyRow } from "./request";
import { hasKeyFields, hasKeys, NO_KEYS, sameColumns } from "./request";

type Version = components["schemas"]["SchemaVersionView"];
type Column = components["schemas"]["ColumnView"];
type Update = (patch: Partial<Form>) => void;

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

/** What the schema history says of the form's one table, and of the source's tables. */
export interface KeyColumns extends CurrentColumns {
  /** Every `schema.table` the source has shown a change of. */
  known: string[];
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
    failed: schemas.isError && !schemas.data,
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
  const { tables, tableDraft: draft } = form;
  const add = useCallback(() => {
    const name = draft.trim();
    if (name === "") {
      return;
    }
    const wrong = tableProblem(name, tables);
    setProblem(wrong);
    if (!wrong) {
      update({ tables: [...tables, name], tableDraft: "" });
    }
  }, [draft, tables, update]);
  const type = useCallback(
    (text: string) => {
      update({ tableDraft: text });
      setProblem(null);
    },
    [update]
  );
  const remove = useCallback(
    (name: string) => update({ tables: tables.filter((t) => t !== name) }),
    [tables, update]
  );
  return (
    <TablePicker
      addLabel="Add table"
      draft={draft}
      error={problem}
      hint="Optional. With no table in the list, every table the pipeline selects is replayed."
      idBase={idBase}
      onAdd={add}
      onDraft={type}
      onRemove={remove}
      suggestions={known.filter((name) => !tables.includes(name))}
      tables={tables}
    />
  );
}

/**
 * Keys of the one table: a field per key column, or JSON. Once something is typed the input stays
 * as it is, whatever a later read of the schema history says.
 */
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
  const filled = hasKeyFields(form);
  const typed = hasKeys(form);
  const json = form.asJson || !(filled || keys.columns);
  const columns = (filled ? form.keyColumns : keys.columns) ?? [];
  const change = useCallback(
    (id: number, column: string, value: string) =>
      update({
        keyTable: table,
        keyColumns: columns,
        keyRows: keyRows.map((r) =>
          r.id === id ? { ...r, values: { ...r.values, [column]: value } } : r
        ),
      }),
    [keyRows, table, columns, update]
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
  const remove = useCallback(
    (id: number) => update({ keyRows: keyRows.filter((r) => r.id !== id) }),
    [keyRows, update]
  );
  const clear = useCallback(() => update(NO_KEYS), [update]);
  const typeJson = useCallback(
    (event: ChangeEvent<HTMLTextAreaElement>) =>
      update({ asJson: true, keyTable: table, keyJson: event.target.value }),
    [table, update]
  );
  const toggle = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      update({ asJson: event.target.checked }),
    [update]
  );
  const clearButton = typed ? (
    <Button onClick={clear} size="sm">
      Clear keys
    </Button>
  ) : null;

  if (tables.length !== 1 || (typed && table !== form.keyTable)) {
    return (
      <div className="flex flex-col items-start gap-1">
        <p className={HINT}>
          {typed
            ? `Keys are typed for ${form.keyTable}: they need it to be the one table in the list.`
            : "To select changes by key, add exactly one table."}
        </p>
        {clearButton}
      </div>
    );
  }
  if (keys.loading && !typed) {
    return <p className={HINT}>Reading the key columns of {table}…</p>;
  }
  const changed = filled && !sameColumns(columns, keys.columns);
  return (
    <fieldset className="flex flex-col gap-2">
      <legend className={`${LABEL} mb-1`}>Keys of {table} (optional)</legend>
      {keys.columns || filled ? (
        <label className="flex items-center gap-2 text-sm">
          <input checked={form.asJson} onChange={toggle} type="checkbox" />
          Enter keys as JSON
        </label>
      ) : null}
      <ColumnsNote
        asJson={form.asJson}
        changed={changed}
        keys={keys}
        table={table}
      />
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
        keyRows.map((row, i) => (
          <KeyInputs
            columns={columns}
            idBase={idBase}
            index={i}
            key={row.id}
            onChange={change}
            onRemove={keyRows.length > 1 ? remove : undefined}
            row={row}
          />
        ))
      )}
      <div className="flex flex-wrap gap-2">
        {json ? null : (
          <Button onClick={add} size="sm">
            Add key
          </Button>
        )}
        {clearButton}
      </div>
    </fieldset>
  );
}

/** Why the key fields do not match the table now, when they do not. */
function ColumnsNote({
  asJson,
  changed,
  keys,
  table,
}: {
  asJson: boolean;
  changed: boolean;
  keys: KeyColumns;
  table: string;
}) {
  if (keys.failed) {
    return (
      <p className="text-failing text-sm">
        The key columns of {table} could not be loaded.
      </p>
    );
  }
  return changed && !asJson && !keys.loading ? (
    <p className="text-failing text-sm">
      The key columns of {table} changed since these were typed.
    </p>
  ) : null;
}

function KeyInputs({
  columns,
  idBase,
  index,
  row,
  onChange,
  onRemove,
}: {
  columns: Column[];
  idBase: string;
  index: number;
  row: KeyRow;
  onChange: (id: number, column: string, value: string) => void;
  onRemove?: (id: number) => void;
}) {
  const type = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      onChange(row.id, event.target.name, event.target.value),
    [onChange, row.id]
  );
  const remove = useCallback(() => onRemove?.(row.id), [onRemove, row.id]);
  return (
    <div className="flex flex-wrap items-end gap-2">
      {columns.map((c) => {
        const hint = `${idBase}-key-${row.id}-${c.name}`;
        return (
          <label
            className="flex min-w-0 flex-1 basis-32 flex-col gap-1"
            key={c.name}
          >
            <span className={HINT}>
              {c.name} (
              <span id={hint}>{TYPE_HINT[c.type_name] ?? c.type_name}</span>)
            </span>
            <input
              aria-describedby={hint}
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
        );
      })}
      {onRemove ? (
        <Button
          aria-label={`Remove key ${index + 1}`}
          onClick={remove}
          size="sm"
        >
          Remove
        </Button>
      ) : null}
    </div>
  );
}
