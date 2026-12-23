import { X } from "lucide-react";
import type { ChangeEvent, KeyboardEvent, ReactNode } from "react";
import { useCallback } from "react";
import { Button } from "./button";

const TABLE_NAME = /^[^\s.]+\.[^\s.]+$/u;

/** The reason `text` is not a table the APIs take, or `null` when it is `schema.table`. */
export function tableProblem(
  text: string,
  taken: readonly string[]
): string | null {
  if (!TABLE_NAME.test(text)) {
    return `"${text}" needs a schema: write it as schema.table, e.g. public.${text.replaceAll(".", "") || "orders"}.`;
  }
  return taken.includes(text) ? `${text} is already in the list.` : null;
}

/** A field that adds `schema.table` names to a list, with suggestions and the list as chips. */
export function TablePicker({
  idBase,
  draft,
  tables,
  suggestions,
  error,
  addLabel = "Add",
  hint,
  onDraft,
  onAdd,
  onRemove,
}: {
  idBase: string;
  draft: string;
  tables: string[];
  suggestions: string[];
  error: string | null;
  addLabel?: string;
  /** One line under the field. */
  hint?: ReactNode;
  onDraft: (text: string) => void;
  onAdd: () => void;
  onRemove: (name: string) => void;
}) {
  const type = useCallback(
    (event: ChangeEvent<HTMLInputElement>) => onDraft(event.target.value),
    [onDraft]
  );
  const press = useCallback(
    (event: KeyboardEvent) => {
      if (event.key === "Enter") {
        event.preventDefault();
        onAdd();
      }
    },
    [onAdd]
  );
  const describedBy = [
    error ? `${idBase}-table-error` : null,
    hint ? `${idBase}-table-hint` : null,
  ]
    .filter(Boolean)
    .join(" ");
  return (
    <div className="flex flex-col gap-1">
      <label className="text-muted text-sm" htmlFor={`${idBase}-table`}>
        Table
      </label>
      <div className="flex gap-2">
        <input
          aria-describedby={describedBy || undefined}
          aria-invalid={error ? true : undefined}
          autoCapitalize="off"
          autoComplete="off"
          className="border-line-strong bg-surface h-8 min-w-0 flex-1 rounded-md border px-2 font-mono text-base"
          id={`${idBase}-table`}
          list={`${idBase}-tables`}
          onChange={type}
          onKeyDown={press}
          placeholder="public.orders"
          spellCheck={false}
          value={draft}
        />
        <Button onClick={onAdd}>{addLabel}</Button>
      </div>
      <datalist id={`${idBase}-tables`}>
        {suggestions.map((name) => (
          <option key={name} value={name} />
        ))}
      </datalist>
      {error ? (
        <p
          className="text-failing text-sm"
          id={`${idBase}-table-error`}
          role="alert"
        >
          {error}
        </p>
      ) : null}
      {hint ? (
        <p className="text-faint text-xs" id={`${idBase}-table-hint`}>
          {hint}
        </p>
      ) : null}
      {tables.length > 0 ? (
        <ul className="flex flex-wrap gap-1.5 pt-1">
          {tables.map((name) => (
            <Chip key={name} name={name} onRemove={onRemove} />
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
