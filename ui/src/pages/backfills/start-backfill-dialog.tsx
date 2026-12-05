import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { X } from "lucide-react";
import type { ChangeEvent, FormEvent, KeyboardEvent } from "react";
import { useCallback, useId, useMemo, useState } from "react";
import { api, unwrap } from "../../api/client";
import { pipelinesQuery, sourcesQuery } from "../../app/queries";
import { Button } from "../../components/ui/button";
import { Dialog } from "../../components/ui/dialog";
import { useToast } from "../../components/ui/toast";
import { problemText } from "./backfill-row";

const FIELD =
  "border-line-strong bg-surface h-8 rounded-md border px-2 text-base";
const TABLE_NAME = /^[^\s.]+\.[^\s.]+$/u;

/** The reason `text` is not a table the start API takes, or `null` when it is `schema.table`. */
function tableProblem(text: string, taken: readonly string[]): string | null {
  if (!TABLE_NAME.test(text)) {
    return `"${text}" needs a schema: write it as schema.table, e.g. public.${text.replaceAll(".", "") || "orders"}.`;
  }
  return taken.includes(text) ? `${text} is already in the list.` : null;
}

/** The key columns typed as `a, b`: trimmed, empty entries dropped. */
function keyColumns(text: string): string[] {
  return text
    .split(",")
    .map((c) => c.trim())
    .filter((c) => c !== "");
}

/** Starts one backfill per table of a source (operator), optionally filtered and for some pipelines. */
export function StartBackfillDialog({
  initialSource,
  onClose,
}: {
  initialSource?: string;
  onClose: () => void;
}) {
  const queryClient = useQueryClient();
  const toast = useToast();
  const formId = useId();
  const sources = useQuery(sourcesQuery).data;
  const allPipelines = useQuery(pipelinesQuery).data;
  const [chosen, setChosen] = useState(initialSource);
  const source = chosen ?? sources?.[0]?.id ?? "";
  const [tables, setTables] = useState<string[]>([]);
  const [draft, setDraft] = useState("");
  const [tableError, setTableError] = useState<string | null>(null);
  const [filter, setFilter] = useState("");
  const [key, setKey] = useState("");
  const [parallelism, setParallelism] = useState("");
  const [picked, setPicked] = useState<readonly string[]>([]);

  const schemas = useQuery({
    queryKey: ["backfill-tables", source],
    queryFn: async () =>
      unwrap(
        await api.GET("/api/v1/sources/{source}/schemas", {
          params: { path: { source } },
        })
      ),
    enabled: source !== "",
  });
  const suggestions = useMemo(
    () =>
      [
        ...new Set(
          (schemas.data ?? []).map((v) => `${v.namespace}.${v.table}`)
        ),
      ].filter((name) => !tables.includes(name)),
    [schemas.data, tables]
  );
  const pipelines = useMemo(
    () => (allPipelines ?? []).filter((p) => p.source === source),
    [allPipelines, source]
  );

  const start = useMutation({
    mutationFn: async (body: {
      source: string;
      tables: string[];
      filter?: string;
      pipelines?: string[];
      key?: string[];
      parallelism?: number;
    }) => unwrap(await api.POST("/api/v1/backfills", { body })),
    onSuccess: async (created) => {
      toast({
        title: `Started ${created.length} backfill${created.length === 1 ? "" : "s"}`,
        tone: "success",
      });
      onClose();
      await queryClient.invalidateQueries({ queryKey: ["backfills"] });
    },
  });

  /** Adds the draft to the list; returns the resulting list, or `null` when the draft is not valid. */
  const commitDraft = useCallback((): string[] | null => {
    const text = draft.trim();
    if (text === "") {
      setTableError(null);
      return tables;
    }
    const problem = tableProblem(text, tables);
    setTableError(problem);
    if (problem) {
      return null;
    }
    setDraft("");
    setTables([...tables, text]);
    return [...tables, text];
  }, [draft, tables]);

  const add = useCallback(() => {
    commitDraft();
  }, [commitDraft]);
  const typeDraft = useCallback((event: ChangeEvent<HTMLInputElement>) => {
    setDraft(event.target.value);
    setTableError(null);
  }, []);
  const draftKey = useCallback(
    (event: KeyboardEvent) => {
      if (event.key === "Enter") {
        event.preventDefault();
        commitDraft();
      }
    },
    [commitDraft]
  );
  const remove = useCallback(
    (name: string) => setTables((prev) => prev.filter((t) => t !== name)),
    []
  );
  const pickSource = useCallback((event: ChangeEvent<HTMLSelectElement>) => {
    setChosen(event.target.value);
    setPicked([]);
    setTables([]);
    setDraft("");
    setTableError(null);
  }, []);
  const typeFilter = useCallback(
    (event: ChangeEvent<HTMLInputElement>) => setFilter(event.target.value),
    []
  );
  const typeKey = useCallback(
    (event: ChangeEvent<HTMLInputElement>) => setKey(event.target.value),
    []
  );
  const typeParallelism = useCallback(
    (event: ChangeEvent<HTMLInputElement>) =>
      setParallelism(event.target.value),
    []
  );
  const togglePipeline = useCallback(
    (id: string) =>
      setPicked((prev) =>
        prev.includes(id) ? prev.filter((p) => p !== id) : [...prev, id]
      ),
    []
  );
  const submit = useCallback(
    (event: FormEvent) => {
      event.preventDefault();
      const list = commitDraft();
      if (list === null) {
        return;
      }
      if (list.length === 0) {
        setTableError("Add at least one table, as schema.table.");
        return;
      }
      const columns = keyColumns(key);
      start.mutate({
        source,
        tables: list,
        ...(filter.trim() === "" ? {} : { filter: filter.trim() }),
        ...(picked.length === 0 ? {} : { pipelines: [...picked] }),
        ...(columns.length === 0 ? {} : { key: columns }),
        ...(parallelism.trim() === ""
          ? {}
          : { parallelism: Number(parallelism) }),
      });
    },
    [commitDraft, start, source, filter, picked, key, parallelism]
  );
  const close = useCallback(
    (isOpen: boolean) => {
      if (!isOpen) {
        onClose();
      }
    },
    [onClose]
  );

  return (
    <Dialog
      description="Copies the current rows of each table to the source's pipelines. The source's reader picks the request up within its poll interval."
      footer={
        <>
          <Button onClick={onClose}>Close</Button>
          <Button
            form={formId}
            pending={start.isPending}
            type="submit"
            variant="primary"
          >
            Start
          </Button>
        </>
      }
      onOpenChange={close}
      open
      title="Start a backfill"
    >
      <form className="flex flex-col gap-4" id={formId} onSubmit={submit}>
        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor={`${formId}-source`}>
            Source
          </label>
          <select
            className={FIELD}
            id={`${formId}-source`}
            onChange={pickSource}
            value={source}
          >
            {(sources ?? []).map((s) => (
              <option key={s.id} value={s.id}>
                {s.id}
              </option>
            ))}
          </select>
        </div>

        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor={`${formId}-table`}>
            Table
          </label>
          <div className="flex gap-2">
            <input
              aria-describedby={
                tableError ? `${formId}-table-error` : undefined
              }
              aria-invalid={tableError ? true : undefined}
              autoCapitalize="off"
              autoComplete="off"
              className={`${FIELD} min-w-0 flex-1 font-mono`}
              id={`${formId}-table`}
              list={`${formId}-tables`}
              onChange={typeDraft}
              onKeyDown={draftKey}
              placeholder="public.orders"
              spellCheck={false}
              value={draft}
            />
            <Button onClick={add}>Add</Button>
          </div>
          <datalist id={`${formId}-tables`}>
            {suggestions.map((name) => (
              <option key={name} value={name} />
            ))}
          </datalist>
          {tableError ? (
            <p
              className="text-failing text-sm"
              id={`${formId}-table-error`}
              role="alert"
            >
              {tableError}
            </p>
          ) : null}
          {tables.length > 0 ? (
            <ul className="flex flex-wrap gap-1.5 pt-1">
              {tables.map((name) => (
                <TableChip key={name} name={name} onRemove={remove} />
              ))}
            </ul>
          ) : null}
        </div>

        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor={`${formId}-filter`}>
            Filter (optional)
          </label>
          <input
            autoCapitalize="off"
            autoComplete="off"
            className={`${FIELD} font-mono`}
            id={`${formId}-filter`}
            onChange={typeFilter}
            placeholder="id > 1000"
            spellCheck={false}
            value={filter}
          />
          <p className="text-faint text-xs">
            A SQL boolean expression; the reader checks it.
          </p>
        </div>

        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor={`${formId}-key`}>
            Key columns (optional)
          </label>
          <input
            autoCapitalize="off"
            autoComplete="off"
            className={`${FIELD} font-mono`}
            id={`${formId}-key`}
            onChange={typeKey}
            placeholder="tenant_id, id"
            spellCheck={false}
            value={key}
          />
          <p className="text-faint text-xs">
            Comma-separated, in order: the columns of a unique index over NOT
            NULL columns. Empty uses the primary key, else the replica identity
            index.
          </p>
        </div>

        <div className="flex flex-col gap-1">
          <label
            className="text-muted text-sm"
            htmlFor={`${formId}-parallelism`}
          >
            Parallel ranges (optional)
          </label>
          <input
            autoComplete="off"
            className={`${FIELD} w-24`}
            id={`${formId}-parallelism`}
            inputMode="numeric"
            max={64}
            min={1}
            onChange={typeParallelism}
            step={1}
            type="number"
            value={parallelism}
          />
          <p className="text-faint text-xs">
            How many key ranges of a table are read at once, 1 to 64. Empty uses
            the source's setting. Above the source's connection limit is fine:
            the extra ranges wait for a free connection.
          </p>
        </div>

        <fieldset className="flex flex-col gap-1">
          <legend className="text-muted text-sm">Pipelines</legend>
          {pipelines.length === 0 ? (
            <p className="text-faint text-sm">No pipeline reads this source.</p>
          ) : (
            <>
              {pipelines.map((p) => (
                <PipelineOption
                  checked={picked.includes(p.id)}
                  id={p.id}
                  key={p.id}
                  onToggle={togglePipeline}
                />
              ))}
              <p className="text-faint text-xs">
                None chosen delivers to every pipeline of the source.
              </p>
            </>
          )}
        </fieldset>

        {start.error ? (
          <p className="text-failing text-sm" role="alert">
            {problemText(start.error)}
          </p>
        ) : null}
      </form>
    </Dialog>
  );
}

function TableChip({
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

function PipelineOption({
  id,
  checked,
  onToggle,
}: {
  id: string;
  checked: boolean;
  onToggle: (id: string) => void;
}) {
  const toggle = useCallback(() => onToggle(id), [onToggle, id]);
  return (
    <label className="flex items-center gap-2 text-base">
      <input checked={checked} onChange={toggle} type="checkbox" />
      {id}
    </label>
  );
}
