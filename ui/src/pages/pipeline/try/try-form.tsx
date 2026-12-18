import type { ChangeEvent, FormEvent, ReactNode } from "react";
import { useCallback, useId } from "react";
import { Button } from "../../../components/ui/button";
import type { TryFields } from "./try-params";
import { MAX_LIMIT, MAX_WAIT_S } from "./try-params";

const FIELD =
  "border-line-strong bg-surface h-8 rounded-md border px-2 text-base";
const OPS = ["insert", "update", "delete", "truncate", "message", "read"];

function Field({
  label,
  htmlFor,
  children,
}: {
  label: string;
  htmlFor: string;
  children: ReactNode;
}) {
  return (
    <div className="flex flex-col gap-1">
      <label className="text-muted text-sm" htmlFor={htmlFor}>
        {label}
      </label>
      {children}
    </div>
  );
}

/** The dry run's filters, and the Run button. */
export function TryForm({
  fields,
  onChange,
  onRun,
  running,
}: {
  fields: TryFields;
  onChange: (fields: TryFields) => void;
  onRun: () => void;
  running: boolean;
}) {
  const ids = {
    table: useId(),
    op: useId(),
    limit: useId(),
    wait: useId(),
  };
  const set = useCallback(
    (key: keyof TryFields) =>
      (e: ChangeEvent<HTMLInputElement | HTMLSelectElement>) =>
        onChange({ ...fields, [key]: e.target.value }),
    [fields, onChange]
  );
  const submit = useCallback(
    (e: FormEvent) => {
      e.preventDefault();
      onRun();
    },
    [onRun]
  );

  return (
    // Out-of-range numbers are clamped by `toParams`, not refused by the browser.
    <form
      className="flex flex-wrap items-end gap-3"
      noValidate
      onSubmit={submit}
    >
      <Field htmlFor={ids.table} label="Table">
        <input
          className={FIELD}
          id={ids.table}
          onChange={set("table")}
          placeholder="public.orders"
          type="text"
          value={fields.table}
        />
      </Field>
      <Field htmlFor={ids.op} label="Operation">
        <select
          className={FIELD}
          id={ids.op}
          onChange={set("op")}
          value={fields.op}
        >
          <option value="">Any</option>
          {OPS.map((o) => (
            <option key={o} value={o}>
              {o}
            </option>
          ))}
        </select>
      </Field>
      <Field htmlFor={ids.limit} label="Limit">
        <input
          className={`${FIELD} w-24`}
          id={ids.limit}
          max={MAX_LIMIT}
          min={1}
          onChange={set("limit")}
          type="number"
          value={fields.limit}
        />
      </Field>
      <Field htmlFor={ids.wait} label="Wait (seconds)">
        <input
          className={`${FIELD} w-24`}
          id={ids.wait}
          max={MAX_WAIT_S}
          min={0}
          onChange={set("wait")}
          type="number"
          value={fields.wait}
        />
      </Field>
      <Button disabled={running} type="submit" variant="primary">
        {running ? "Running…" : "Run"}
      </Button>
    </form>
  );
}
