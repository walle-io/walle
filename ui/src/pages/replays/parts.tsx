import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useCallback } from "react";
import { api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import { Button } from "../../components/ui/button";
import { ConfirmDialog } from "../../components/ui/confirm-dialog";
import { formatNumber } from "../../components/ui/format";
import { problemText } from "../../components/ui/problem-text";
import { RoleGate } from "../../components/ui/role-gate";
import { useToast } from "../../components/ui/toast";
import type { ReplayView } from "./queries";
import { isOpen } from "./queries";

export function NeedsDataRead() {
  return <Badge>Needs data:read</Badge>;
}

type WaitReason = components["schemas"]["ReplayWaitReason"];

const WAITS: Record<WaitReason, string> = {
  paused: "pipeline paused",
  sink: "waits for the sink",
  lookup: "waits for a lookup",
  python: "waits for a Python call",
  log: "waits for the log",
  setup: "cannot start its run yet",
  max_running: "waits for its turn",
  no_instance: "no instance can run it",
};

/** Why an open replay does not move, in short; the detail page has the reason in full. */
export function WaitingLabel({ replay: r }: { replay: ReplayView }) {
  return r.waiting ? (
    <span className="text-lagging text-xs">{WAITS[r.waiting.reason]}</span>
  ) : null;
}

/** The sink a replay goes to, and what decides the address there if not that sink. */
export const targetText = (r: Pick<ReplayView, "target" | "routed_by">) =>
  `${r.target ?? "own sink"}${
    r.routed_by.length > 0 ? ` (routed by ${r.routed_by.join(", ")})` : ""
  }`;

/** How far a replay is: log entries left of those in its ranges, when that is known. */
export function ReplayProgress({ replay: r }: { replay: ReplayView }) {
  const total = r.ranges.reduce((sum, x) => sum + (x.to - x.from), 0);
  const left = r.entries_left;
  if (left === null) {
    return (
      <span className="num">
        Entries left unknown, of {formatNumber(total)}
      </span>
    );
  }
  const percent =
    total > 0 ? Math.max(0, Math.floor(((total - left) / total) * 100)) : 100;
  return (
    <div className="flex flex-col gap-1">
      <span className="num">
        {formatNumber(left)} of {formatNumber(total)} entries left
      </span>
      <progress
        aria-label={`${r.id} progress`}
        className="h-1.5 w-24"
        max={100}
        value={percent}
      />
    </div>
  );
}

export function ReplayCounters({ replay: r }: { replay: ReplayView }) {
  return (
    <span className="num">
      {isOpen(r) || r.counts_final ? "" : "at least "}
      {formatNumber(r.delivered)} delivered, {formatNumber(r.filtered)}{" "}
      filtered, {formatNumber(r.skipped)} skipped
      {r.undelivered > 0 ? (
        <strong className="text-failing">
          , {formatNumber(r.undelivered)} undelivered
        </strong>
      ) : null}
    </span>
  );
}

/** Asks to cancel an open replay (operator); the page holds the question itself. */
export function CancelButton({
  replay: r,
  onAsk,
}: {
  replay: ReplayView;
  onAsk: (id: string) => void;
}) {
  const ask = useCallback(() => onAsk(r.id), [onAsk, r.id]);
  return isOpen(r) ? (
    <RoleGate mode="hide" op="POST /api/v1/replays/{id}/cancel">
      <Button aria-label={`Cancel ${r.id}`} onClick={ask} size="sm">
        Cancel
      </Button>
    </RoleGate>
  ) : null;
}

/**
 * The question before a cancel, and its answer. It belongs to the page, not to a row: a poll or a
 * state filter can take the row away while the question is open.
 */
export function CancelDialog({
  id,
  onClose,
}: {
  id: string;
  /** Closes the question about `id`, if that is still the one open. */
  onClose: (id: string) => void;
}) {
  const queryClient = useQueryClient();
  const toast = useToast();
  // Not awaited: the answer is shown without waiting for the list.
  const refresh = useCallback(() => {
    queryClient.invalidateQueries({ queryKey: ["replays"] });
    queryClient.invalidateQueries({ queryKey: ["replay", id] });
  }, [queryClient, id]);
  const cancel = useMutation({
    // Offline it fails at once: it must not be queued and sent later.
    networkMode: "always",
    mutationFn: async () =>
      unwrap(
        await api.POST("/api/v1/replays/{id}/cancel", {
          params: { path: { id } },
        })
      ),
    onSuccess: () => {
      onClose(id);
      // The same whether this call ended it or someone else's did.
      toast({ title: `${id} is cancelled`, tone: "success" });
      refresh();
    },
    // It ended on its own, or the answer was lost: show how it stands now.
    onError: refresh,
  });
  const { mutate } = cancel;
  const close = useCallback(
    (open: boolean) => {
      if (!open) {
        onClose(id);
      }
    },
    [onClose, id]
  );
  const confirm = useCallback(() => mutate(), [mutate]);
  return (
    <ConfirmDialog
      confirmLabel="Cancel replay"
      description="Stops the replay. Changes already delivered stay delivered, and it cannot be resumed."
      dismissLabel="Keep running"
      error={cancel.error ? problemText(cancel.error) : undefined}
      onConfirm={confirm}
      onOpenChange={close}
      open
      pending={cancel.isPending}
      title={`Cancel ${id}?`}
      tone="danger"
    />
  );
}
