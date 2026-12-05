import { useMutation, useQueryClient } from "@tanstack/react-query";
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
import { Td, Tr } from "../../components/ui/table";
import { useToast } from "../../components/ui/toast";

type BackfillView = components["schemas"]["BackfillView"];
type BackfillState = components["schemas"]["BackfillState"];
type KeySource = components["schemas"]["KeySource"];

const KEY_SOURCE: Record<KeySource, string> = {
  primary_key: "primary key",
  replica_identity: "replica identity index",
  declared: "declared",
  ctid: "ctid",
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
      <GaveUp b={b} />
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

/** One backfill: table, state, progress, filter, receivers, times, and cancel while it can be. */
export function BackfillRow({ backfill: b }: { backfill: BackfillView }) {
  const active = b.state === "pending" || b.state === "running";
  return (
    <Tr>
      <Td label="Backfill">
        <span className="font-mono">{b.id}</span>
        <span className="text-faint ml-2 text-xs">{b.source}</span>
        {b.initial ? (
          <span className="ml-2">
            <Badge>initial snapshot</Badge>
          </span>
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
  );
}
