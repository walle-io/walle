import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Pause, Play, TriangleAlert } from "lucide-react";
import type { ChangeEvent } from "react";
import { useCallback, useId, useState } from "react";
import { api, unwrap } from "../../api/client";
import type { components } from "../../api/schema.gen";
import { Button } from "../../components/ui/button";
import { ConfirmDialog } from "../../components/ui/confirm-dialog";
import { formatNumber } from "../../components/ui/format";
import { RoleGate } from "../../components/ui/role-gate";
import { useToast } from "../../components/ui/toast";
import { describeLimits } from "./backlog-panel";

type PipelineStatus = components["schemas"]["PipelineStatus"];
type PauseView = components["schemas"]["PauseView"];

const MAX_REASON = 512;

function problemText(error: unknown): string {
  return error instanceof Error ? error.message : "Request failed";
}

/**
 * Pauses and resumes a pipeline (operator). A pause stops the workers only; the reader keeps
 * filling walle's log, so the pause asks first and the long-pause warning stays on screen.
 */
export function PauseControl({ pipeline }: { pipeline: PipelineStatus }) {
  const { id } = pipeline;
  const queryClient = useQueryClient();
  const toast = useToast();
  const [open, setOpen] = useState(false);
  const [reason, setReason] = useState("");
  // The answer to our own pause, shown until the next poll brings the stored state.
  // It is dropped once the stored state has changed since (`changed_at` moved).
  const [answer, setAnswer] = useState<{
    view: PauseView;
    since: string | null;
  } | null>(null);
  const reasonId = useId();
  const changedAt = pipeline.paused.changed_at;

  const settled = useCallback(async () => {
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: ["pipeline", id] }),
      queryClient.invalidateQueries({ queryKey: ["pipelines"] }),
    ]);
  }, [queryClient, id]);

  const pause = useMutation({
    mutationFn: async (text: string) =>
      unwrap(
        await api.POST("/api/v1/pipelines/{pipeline}/pause", {
          params: { path: { pipeline: id } },
          body: text === "" ? {} : { reason: text },
        })
      ),
    onSuccess: async (result) => {
      setAnswer({ view: result, since: changedAt });
      setOpen(false);
      toast({ title: `Paused ${id}`, tone: "success" });
      await settled();
    },
    onError: (error) =>
      toast({
        title: `Could not pause ${id}`,
        description: problemText(error),
        tone: "error",
      }),
  });
  const resume = useMutation({
    mutationFn: async () =>
      unwrap(
        await api.POST("/api/v1/pipelines/{pipeline}/resume", {
          params: { path: { pipeline: id } },
          body: {},
        })
      ),
    onSuccess: async () => {
      setAnswer(null);
      toast({ title: `Resumed ${id}`, tone: "success" });
      await settled();
    },
    onError: (error) =>
      toast({
        title: `Could not resume ${id}`,
        description: problemText(error),
        tone: "error",
      }),
  });

  const view =
    answer && answer.since === changedAt ? answer.view : pipeline.paused;
  const paused = view.requested;
  const openDialog = useCallback(() => setOpen(true), []);
  const closeDialog = useCallback((next: boolean) => {
    setOpen(next);
    if (!next) {
      setReason("");
    }
  }, []);
  const confirm = useCallback(
    () => pause.mutate(reason.trim()),
    [pause, reason]
  );
  const doResume = useCallback(() => resume.mutate(), [resume]);
  const typeReason = useCallback(
    (event: ChangeEvent<HTMLTextAreaElement>) => setReason(event.target.value),
    []
  );

  return (
    <div className="flex flex-col items-start gap-3">
      {paused ? (
        <RoleGate mode="disable" op="POST /api/v1/pipelines/{pipeline}/resume">
          <Button
            onClick={doResume}
            pending={resume.isPending}
            variant="primary"
          >
            <Play aria-hidden="true" className="size-4" />
            Resume
          </Button>
        </RoleGate>
      ) : (
        <RoleGate mode="disable" op="POST /api/v1/pipelines/{pipeline}/pause">
          <Button onClick={openDialog}>
            <Pause aria-hidden="true" className="size-4" />
            Pause
          </Button>
        </RoleGate>
      )}

      {paused ? (
        <div
          className="border-line bg-paused-soft text-ink flex max-w-2xl flex-col gap-1 rounded-md border px-3 py-2 text-sm"
          role="status"
        >
          <p className="flex items-center gap-1.5 font-medium">
            <TriangleAlert aria-hidden="true" className="text-paused size-4" />
            Paused{view.changed_by ? ` by ${view.changed_by}` : ""}
            {view.reason ? `: ${view.reason}` : ""}
          </p>
          <p className="text-muted">
            Backlog{" "}
            <span className="num">{formatNumber(view.backlog.changes)}</span>{" "}
            changes
            {view.backlog.ingest_per_sec === null
              ? ""
              : `, growing by ${formatNumber(view.backlog.ingest_per_sec)}/s`}
            .
          </p>
          {view.warnings.map((w) => (
            <p key={w}>{w}</p>
          ))}
        </div>
      ) : null}

      <ConfirmDialog
        confirmLabel="Pause"
        description="Workers stop delivering. The reader keeps streaming into walle's log, so the slot keeps advancing and the source is untouched."
        onConfirm={confirm}
        onOpenChange={closeDialog}
        open={open}
        pending={pause.isPending}
        title={`Pause ${id}?`}
      >
        <p className="text-muted text-sm">
          While paused the backlog grows by the source's change rate, and all of
          it is delivered on resume. Backlog limits:{" "}
          {describeLimits(pipeline.backlog.limits)}.
        </p>
        <div className="flex flex-col gap-1.5">
          <label className="text-sm" htmlFor={reasonId}>
            Reason (optional)
          </label>
          <textarea
            className="border-line-strong bg-surface placeholder:text-faint min-h-16 rounded-md border px-2 py-1.5 text-base"
            id={reasonId}
            maxLength={MAX_REASON}
            onChange={typeReason}
            placeholder="sink maintenance"
            value={reason}
          />
        </div>
      </ConfirmDialog>
    </div>
  );
}
