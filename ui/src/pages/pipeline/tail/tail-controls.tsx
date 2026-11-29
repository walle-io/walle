import { Pause, Play, Square } from "lucide-react";
import type { ChangeEvent, FormEvent, ReactNode } from "react";
import { useCallback, useId, useState } from "react";
import { Button } from "../../../components/ui/button";
import type { TailParams } from "../../../lib/sse";

const FIELD =
  "border-line-strong bg-surface h-8 rounded-md border px-2 text-base";
const OPS = ["insert", "update", "delete", "truncate", "message", "read"];
export const MAX_LIMIT = 10_000;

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

/** Filters (applied by restarting the stream), pause/resume and stop. */
export function TailControls({
  streaming,
  paused,
  buffered,
  onApply,
  onTogglePause,
  onStop,
}: {
  streaming: boolean;
  paused: boolean;
  buffered: number;
  onApply: (params: TailParams) => void;
  onTogglePause: () => void;
  onStop: () => void;
}) {
  const [table, setTable] = useState("");
  const [op, setOp] = useState("");
  const [limit, setLimit] = useState("");

  const ids = { table: useId(), op: useId(), limit: useId() };
  const onTable = useCallback(
    (e: ChangeEvent<HTMLInputElement>) => setTable(e.target.value),
    []
  );
  const onOp = useCallback(
    (e: ChangeEvent<HTMLSelectElement>) => setOp(e.target.value),
    []
  );
  const onLimit = useCallback(
    (e: ChangeEvent<HTMLInputElement>) => setLimit(e.target.value),
    []
  );
  const submit = useCallback(
    (e: FormEvent) => {
      e.preventDefault();
      const n = Number.parseInt(limit, 10);
      onApply({
        table: table.trim() || undefined,
        op: op || undefined,
        limit: Number.isInteger(n) && n >= 1 && n <= MAX_LIMIT ? n : undefined,
      });
    },
    [limit, table, op, onApply]
  );

  return (
    <div className="flex flex-wrap items-end gap-3">
      <form className="flex flex-wrap items-end gap-3" onSubmit={submit}>
        <Field htmlFor={ids.table} label="Table">
          <input
            className={FIELD}
            id={ids.table}
            onChange={onTable}
            placeholder="public.orders"
            type="text"
            value={table}
          />
        </Field>
        <Field htmlFor={ids.op} label="Operation">
          <select className={FIELD} id={ids.op} onChange={onOp} value={op}>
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
            className={`${FIELD} w-28`}
            id={ids.limit}
            max={MAX_LIMIT}
            min={1}
            onChange={onLimit}
            type="number"
            value={limit}
          />
        </Field>
        <Button type="submit" variant="primary">
          Apply
        </Button>
      </form>
      <div className="flex items-center gap-2">
        <Button disabled={!streaming} onClick={onTogglePause}>
          {paused ? (
            <Play aria-hidden="true" className="size-4" />
          ) : (
            <Pause aria-hidden="true" className="size-4" />
          )}
          {paused ? "Resume tail" : "Pause tail"}
        </Button>
        <Button disabled={!streaming} onClick={onStop}>
          <Square aria-hidden="true" className="size-4" />
          Stop
        </Button>
        {paused ? (
          <span className="text-muted text-sm">{buffered} buffered</span>
        ) : null}
      </div>
    </div>
  );
}
