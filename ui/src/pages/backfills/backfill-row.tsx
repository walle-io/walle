import { useMutation, useQueryClient } from "@tanstack/react-query";
import { ChevronDown, ChevronRight } from "lucide-react";
import { useCallback, useState } from "react";
import { ApiProblem, api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { hasDataRead } from "../../auth/can";
import { useMe } from "../../auth/me";
import type { Status } from "../../components/ui/badge";
import { Badge, StatusBadge } from "../../components/ui/badge";
import { Button } from "../../components/ui/button";
import { ConfirmDialog } from "../../components/ui/confirm-dialog";
import { formatAgo, formatNumber } from "../../components/ui/format";
import { RoleGate } from "../../components/ui/role-gate";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";
import { useToast } from "../../components/ui/toast";

type BackfillView = components["schemas"]["BackfillView"];
type BackfillState = components["schemas"]["BackfillState"];
type KeySource = components["schemas"]["KeySource"];
type RangeView = components["schemas"]["RangeView"];

const KEY_SOURCE: Record<KeySource, string> = {
  primary_key: "primary key",
  replica_identity: "replica identity index",
  declared: "declared",
};

/** Where the key the table is read in comes from, with its columns once resolved. */
function keyText(b: BackfillView): string | null {
  if (b.key_source) {
    const columns = b.key_columns?.length
      ? ` (${b.key_columns.join(", ")})`
      : "";
    return `${KEY_SOURCE[b.key_source]}${columns}`;
  }
  return b.key?.length ? `declared (${b.key.join(", ")})` : null;
}

const STATE_STATUS: Record<BackfillState, Status> = {
  pending: "paused",
  running: "healthy",
  completed: "healthy",
  cancelled: "paused",
  failed: "failing",
};

/** The text of a failed request: the problem's detail when it has one. */
export function problemText(error: unknown): string {
  if (error instanceof ApiProblem) {
    return error.detail ?? error.title;
  }
  return error instanceof Error ? error.message : "Request failed";
}

function Stamp({ iso }: { iso: string }) {
  return (
    <time dateTime={iso} title={iso}>
      {formatAgo(iso)}
    </time>
  );
}

function Progress({ b }: { b: BackfillView }) {
  const estimate = b.estimated_rows;
  const percent =
    estimate && estimate > 0
      ? Math.min(100, Math.floor((b.rows / estimate) * 100))
      : null;
  const done = b.state === "completed";
  return (
    <div className="flex flex-col gap-1">
      <span className="num">
        {formatNumber(b.rows)} rows
        {percent !== null && !done ? (
          <span className="text-muted ml-1">{percent}%</span>
        ) : null}
      </span>
      {percent !== null && !done ? (
        <progress
          aria-label={`${b.id} progress`}
          className="h-1.5 w-24"
          max={100}
          value={percent}
        />
      ) : null}
      <span className="text-faint text-xs">
        {formatNumber(b.chunks)} chunks
        {b.evicted > 0 ? `, ${formatNumber(b.evicted)} evicted` : ""}
      </span>
      {b.followups > 0 ? (
        <span className="text-faint text-xs">
          {formatNumber(b.followups)} pending follow-up
          {b.followups === 1 ? "" : "s"}
        </span>
      ) : null}
      <GaveUp b={b} />
    </div>
  );
}

/** Where a range is: reading its key space, re-reading keys it could not settle, or done. */
function rangeState(r: RangeView): string {
  if (!r.exhausted) {
    return "reading";
  }
  return r.followups > 0 ? "re-reading" : "done";
}

/** A range bound: its key text, `start` or `end` for an open end, `hidden` without `data:read`. */
function Bound({
  value,
  open,
}: {
  value: string | null | undefined;
  open: string;
}) {
  if (value === undefined) {
    return <span className="text-faint">hidden</span>;
  }
  if (value === null) {
    return <span className="text-faint">{open}</span>;
  }
  return <span className="font-mono">{value}</span>;
}

/** The key ranges a table is read in, each with its own progress. */
function RangeTable({ b }: { b: BackfillView }) {
  const hidden = b.ranges.some((r) => r.lo === undefined || r.hi === undefined);
  return (
    <div className="flex flex-col gap-2 py-1">
      <Table aria-label={`${b.id} ranges`}>
        <THead>
          <Tr>
            <Th>Range</Th>
            <Th>From</Th>
            <Th>To</Th>
            <Th>State</Th>
            <Th>Rows</Th>
            <Th>Chunks</Th>
            <Th>Evicted</Th>
            <Th>Follow-ups</Th>
            <Th>Gave up</Th>
          </Tr>
        </THead>
        <TBody>
          {b.ranges.map((r) => (
            <Tr key={r.no}>
              <Td label="Range">{r.no}</Td>
              <Td label="From">
                <Bound open="start" value={r.lo} />
              </Td>
              <Td label="To">
                <Bound open="end" value={r.hi} />
              </Td>
              <Td label="State">{rangeState(r)}</Td>
              <Td label="Rows" numeric>
                {formatNumber(r.rows)}
              </Td>
              <Td label="Chunks" numeric>
                {formatNumber(r.chunks)}
              </Td>
              <Td label="Evicted" numeric>
                {formatNumber(r.evicted)}
              </Td>
              <Td label="Follow-ups" numeric>
                {formatNumber(r.followups)}
              </Td>
              <Td label="Gave up" numeric>
                {formatNumber(r.gave_up)}
              </Td>
            </Tr>
          ))}
        </TBody>
      </Table>
      {hidden ? (
        <p className="text-faint text-xs">Range bounds need data:read.</p>
      ) : null}
    </div>
  );
}

/** A key as `(a, b)`: one entry per key column, `NULL` for a NULL. */
function keyLabel(key: (string | null)[]): string {
  return `(${key.map((part) => part ?? "NULL").join(", ")})`;
}

/**
 * Follow-up keys the reader gave up on (evicted by partial updates three times). The count is
 * always shown; the keys, which are row data, only come with `data:read`.
 */
function GaveUp({ b }: { b: BackfillView }) {
  const { count, recent_keys: keys } = b.gave_up;
  if (count === 0) {
    return null;
  }
  const label = `${formatNumber(count)} gave up`;
  if (!keys || keys.length === 0) {
    return <span className="text-lagging text-xs">{label}</span>;
  }
  return (
    <details className="text-xs">
      <summary className="text-lagging cursor-pointer">{label}</summary>
      <p className="text-faint mt-1">
        {keys.length < count
          ? `Last ${formatNumber(keys.length)} of ${formatNumber(count)} keys`
          : "Keys"}
        , oldest first
      </p>
      <ul className="mt-1 max-h-40 overflow-y-auto font-mono">
        {keys.map((key, i) => (
          // The list is append-only text, so the index is its identity.
          // biome-ignore lint/suspicious/noArrayIndexKey: keys can repeat after a restart
          <li key={`${i}-${keyLabel(key)}`}>{keyLabel(key)}</li>
        ))}
      </ul>
    </details>
  );
}

function FilterCell({ b }: { b: BackfillView }) {
  const dataRead = hasDataRead(useMe().data);
  if (b.filter === undefined && !dataRead) {
    return <Badge tone="neutral">Needs data:read</Badge>;
  }
  if (b.filter === undefined || b.filter === null || b.filter === "") {
    return <span className="text-faint">all rows</span>;
  }
  return <code className="bg-sunken rounded-sm px-1 py-0.5">{b.filter}</code>;
}

function Cancel({ b }: { b: BackfillView }) {
  const queryClient = useQueryClient();
  const toast = useToast();
  const [asking, setAsking] = useState(false);
  const cancel = useMutation({
    mutationFn: async () =>
      unwrap(
        await api.POST("/api/v1/backfills/{id}/cancel", {
          params: { path: { id: b.id } },
        })
      ),
    onSuccess: async () => {
      setAsking(false);
      toast({ title: `Cancelled ${b.id}`, tone: "success" });
      await queryClient.invalidateQueries({ queryKey: ["backfills"] });
    },
  });
  const { reset, mutate } = cancel;
  const ask = useCallback(() => {
    reset();
    setAsking(true);
  }, [reset]);
  const close = useCallback(
    (isOpen: boolean) => {
      if (!isOpen) {
        setAsking(false);
        reset();
      }
    },
    [reset]
  );
  const confirm = useCallback(() => mutate(), [mutate]);
  return (
    <>
      <RoleGate mode="disable" op="POST /api/v1/backfills/{id}/cancel">
        <Button aria-label={`Cancel ${b.id}`} onClick={ask} size="sm">
          Cancel
        </Button>
      </RoleGate>
      <ConfirmDialog
        confirmLabel="Cancel backfill"
        description="Stops the copy. Rows already delivered stay delivered. The source's reader acts on it within its poll interval."
        error={cancel.error ? problemText(cancel.error) : undefined}
        onConfirm={confirm}
        onOpenChange={close}
        open={asking}
        pending={cancel.isPending}
        title={`Cancel ${b.id}?`}
        tone="danger"
      />
    </>
  );
}

/** The columns of the backfills table: the expansion of a row spans them all. */
const COLUMNS = 9;

/**
 * One backfill: table, state, progress, filter, receivers, times, and cancel while it can be. A
 * table read in several key ranges expands to a row of them.
 */
export function BackfillRow({ backfill: b }: { backfill: BackfillView }) {
  const active = b.state === "pending" || b.state === "running";
  const [expanded, setExpanded] = useState(false);
  const toggle = useCallback(() => setExpanded((open) => !open), []);
  const several = b.ranges.length > 1;
  const Chevron = expanded ? ChevronDown : ChevronRight;
  return (
    <>
      <Tr>
        <Td label="Backfill">
          <div className="flex items-center gap-1">
            {several ? (
              <button
                aria-expanded={expanded}
                aria-label={`${expanded ? "Hide" : "Show"} ranges of ${b.id}`}
                className="hover:bg-hover inline-flex size-5 items-center justify-center rounded-sm"
                onClick={toggle}
                type="button"
              >
                <Chevron aria-hidden="true" className="size-3.5" />
              </button>
            ) : null}
            <span className="font-mono">{b.id}</span>
            <span className="text-faint ml-1 text-xs">{b.source}</span>
            {b.initial ? (
              <span className="ml-2">
                <Badge>initial snapshot</Badge>
              </span>
            ) : null}
          </div>
          {several ? (
            <span className="text-faint text-xs">{b.ranges.length} ranges</span>
          ) : null}
        </Td>
        <Td label="Table">
          <div className="flex flex-col gap-1">
            <span className="font-mono">{`${b.namespace}.${b.table}`}</span>
            {keyText(b) ? (
              <span
                className="text-faint text-xs"
                title="Key the table is read in"
              >
                {keyText(b)}
              </span>
            ) : null}
          </div>
        </Td>
        <Td label="State">
          <div className="flex flex-col gap-1">
            <StatusBadge label={b.state} status={STATE_STATUS[b.state]} />
            {b.error ? (
              <span className="text-failing max-w-64 text-xs break-words">
                {b.error}
              </span>
            ) : null}
          </div>
        </Td>
        <Td label="Progress">
          <Progress b={b} />
        </Td>
        <Td label="Filter">
          <FilterCell b={b} />
        </Td>
        <Td label="Pipelines">
          {b.pipelines && b.pipelines.length > 0 ? (
            b.pipelines.join(", ")
          ) : (
            <span className="text-faint">every pipeline</span>
          )}
        </Td>
        <Td label="Created">
          <Stamp iso={b.created_at} />
        </Td>
        <Td label="Finished">
          {b.finished_at ? (
            <Stamp iso={b.finished_at} />
          ) : (
            <span className="text-faint">
              updated <Stamp iso={b.updated_at} />
            </span>
          )}
        </Td>
        <Td className="text-right">{active ? <Cancel b={b} /> : null}</Td>
      </Tr>
      {several && expanded ? (
        <Tr>
          <Td colSpan={COLUMNS}>
            <RangeTable b={b} />
          </Td>
        </Tr>
      ) : null}
    </>
  );
}
