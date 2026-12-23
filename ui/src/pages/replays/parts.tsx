import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useCallback, useState } from "react";
import { api, unwrap } from "../../api/client";
import type { Status } from "../../components/ui/badge";
import { Badge, StatusBadge } from "../../components/ui/badge";
import { Button } from "../../components/ui/button";
import { ConfirmDialog } from "../../components/ui/confirm-dialog";
import { formatAgo, formatNumber } from "../../components/ui/format";
import { RoleGate } from "../../components/ui/role-gate";
import { useToast } from "../../components/ui/toast";
import { problemText } from "../backfills/backfill-row";
import type { ReplayState, ReplayView } from "./queries";
import { isOpen } from "./queries";

const STATE_STATUS: Record<ReplayState, Status> = {
  pending: "paused",
  running: "healthy",
  completed: "healthy",
  cancelled: "paused",
  failed: "failing",
};

export function ReplayStateBadge({ state }: { state: ReplayState }) {
  return <StatusBadge label={state} status={STATE_STATUS[state]} />;
}

export function Stamp({ iso }: { iso: string }) {
  return (
    <time dateTime={iso} title={iso}>
      {formatAgo(iso)}
    </time>
  );
}

export function NeedsDataRead() {
  return <Badge>Needs data:read</Badge>;
}

/** The sink a replay goes to. */
export const targetText = (target: string | null) => target ?? "own sink";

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
      {formatNumber(r.delivered)} delivered, {formatNumber(r.filtered)}{" "}
      filtered, {formatNumber(r.skipped)} skipped
    </span>
  );
}

/**
 * Cancel of an open replay (operator), asking first. It stays mounted when the replay ends, so
 * that an open question keeps its answer on screen.
 */
export function CancelReplay({ replay: r }: { replay: ReplayView }) {
  const queryClient = useQueryClient();
  const toast = useToast();
  const [asking, setAsking] = useState(false);
  const refresh = useCallback(
    () =>
      Promise.all([
        queryClient.invalidateQueries({ queryKey: ["replays"] }),
        queryClient.invalidateQueries({ queryKey: ["replay", r.id] }),
      ]),
    [queryClient, r.id]
  );
  const cancel = useMutation({
    mutationFn: async () =>
      unwrap(
        await api.POST("/api/v1/replays/{id}/cancel", {
          params: { path: { id: r.id } },
        })
      ),
    onSuccess: async () => {
      setAsking(false);
      // The same whether this call ended it or someone else's did.
      toast({ title: `${r.id} is cancelled`, tone: "success" });
      await refresh();
    },
    // It ended on its own, or the answer was lost: show how it stands now.
    onError: refresh,
  });
  const { reset, mutate } = cancel;
  const ask = useCallback(() => {
    reset();
    setAsking(true);
  }, [reset]);
  const close = useCallback(
    (open: boolean) => {
      if (!open) {
        setAsking(false);
        reset();
      }
    },
    [reset]
  );
  const confirm = useCallback(() => mutate(), [mutate]);
  return (
    <>
      {isOpen(r) ? (
        <RoleGate mode="hide" op="POST /api/v1/replays/{id}/cancel">
          <Button aria-label={`Cancel ${r.id}`} onClick={ask} size="sm">
            Cancel
          </Button>
        </RoleGate>
      ) : null}
      <ConfirmDialog
        confirmLabel="Cancel replay"
        description="Stops the replay. Changes already delivered stay delivered, and it cannot be resumed."
        error={cancel.error ? problemText(cancel.error) : undefined}
        onConfirm={confirm}
        onOpenChange={close}
        open={asking}
        pending={cancel.isPending}
        title={`Cancel ${r.id}?`}
        tone="danger"
      />
    </>
  );
}
