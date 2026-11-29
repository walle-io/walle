import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useCallback, useState } from "react";
import { api, unwrap } from "../../../api/client";
import { Button } from "../../../components/ui/button";
import { ConfirmDialog } from "../../../components/ui/confirm-dialog";
import { RoleGate } from "../../../components/ui/role-gate";
import { useToast } from "../../../components/ui/toast";

type Action = "retry" | "retry-all" | "skip" | "discard" | "discard-all";

const plural = (n: number) => `${n} change${n === 1 ? "" : "s"}`;

function problemText(error: unknown): string {
  return error instanceof Error ? error.message : "Request failed";
}

/**
 * Retry, skip and discard (operator). Every action says how many changes it touches before it
 * runs; "discard all" also asks for the pipeline id, because it removes retrying changes too.
 */
export function DlqActions({
  pipeline,
  selected,
  dead,
  parked,
  onDone,
}: {
  pipeline: string;
  selected: readonly number[];
  /** Dead entries now, from the pipeline status. */
  dead: number;
  /** Retrying plus dead entries now, from the pipeline status. */
  parked: number;
  onDone: () => void;
}) {
  const queryClient = useQueryClient();
  const toast = useToast();
  const [action, setAction] = useState<Action | null>(null);
  const [asOf, setAsOf] = useState(() => Date.now());
  const [warnings, setWarnings] = useState<string[]>([]);
  const path = { params: { path: { pipeline } } };

  const run = useMutation({
    mutationFn: async (a: Action) => {
      switch (a) {
        case "retry":
          return retried(
            unwrap(
              await api.POST("/api/v1/pipelines/{pipeline}/dlq/retry", {
                ...path,
                body: { ids: [...selected] },
              })
            )
          );
        case "retry-all":
          return retried(
            unwrap(
              await api.POST("/api/v1/pipelines/{pipeline}/dlq/retry", {
                ...path,
                body: { all_dead: true },
              })
            )
          );
        case "skip":
          return {
            count: unwrap(
              await api.POST("/api/v1/pipelines/{pipeline}/dlq/skip", {
                ...path,
                body: { ids: [...selected] },
              })
            ).skipped,
            warnings: [] as string[],
          };
        case "discard":
          return {
            count: unwrap(
              await api.POST("/api/v1/pipelines/{pipeline}/dlq/discard", {
                ...path,
                body: { ids: [...selected] },
              })
            ).discarded,
            warnings: [] as string[],
          };
        default:
          return {
            count: unwrap(
              await api.POST("/api/v1/pipelines/{pipeline}/dlq/discard", {
                ...path,
                body: { all: true, confirm: true },
              })
            ).discarded,
            warnings: [] as string[],
          };
      }
    },
    onSuccess: async (result, a) => {
      setWarnings(result.warnings);
      setAction(null);
      onDone();
      toast({ title: DONE[a](result.count), tone: "success" });
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: ["dlq", pipeline] }),
        queryClient.invalidateQueries({ queryKey: ["pipeline", pipeline] }),
      ]);
    },
  });

  const { reset } = run;
  const close = useCallback(
    (isOpen: boolean) => {
      if (!isOpen) {
        setAction(null);
        reset();
      }
    },
    [reset]
  );
  const confirm = useCallback(() => {
    if (action) {
      reset();
      run.mutate(action);
    }
  }, [action, run, reset]);
  const open = useCallback(
    (a: Action) => () => {
      reset();
      setAsOf(Date.now());
      setAction(a);
      if (a === "retry-all" || a === "discard-all") {
        // The counts come from a poll that can be 5 s old: refresh them as the dialog opens.
        queryClient
          .refetchQueries({ queryKey: ["pipeline", pipeline] })
          .then(() => setAsOf(Date.now()));
      }
    },
    [reset, queryClient, pipeline]
  );

  const n = selected.length;
  const copy = action ? describe(action, n, dead, parked, asOf) : null;

  return (
    <div className="flex flex-col gap-2">
      <div className="flex flex-wrap gap-2">
        <RoleGate
          mode="disable"
          op="POST /api/v1/pipelines/{pipeline}/dlq/retry"
        >
          <Button disabled={n === 0} onClick={open("retry")}>
            Retry selected ({n})
          </Button>
        </RoleGate>
        <RoleGate
          mode="disable"
          op="POST /api/v1/pipelines/{pipeline}/dlq/retry"
        >
          <Button disabled={dead === 0} onClick={open("retry-all")}>
            Retry all dead ({dead})
          </Button>
        </RoleGate>
        <RoleGate
          mode="disable"
          op="POST /api/v1/pipelines/{pipeline}/dlq/skip"
        >
          <Button disabled={n === 0} onClick={open("skip")}>
            Skip selected ({n})
          </Button>
        </RoleGate>
        <RoleGate
          mode="disable"
          op="POST /api/v1/pipelines/{pipeline}/dlq/discard"
        >
          <Button disabled={n === 0} onClick={open("discard")} variant="danger">
            Discard selected ({n})
          </Button>
        </RoleGate>
        <RoleGate
          mode="disable"
          op="POST /api/v1/pipelines/{pipeline}/dlq/discard"
        >
          <Button
            disabled={parked === 0}
            onClick={open("discard-all")}
            variant="danger"
          >
            Discard all
          </Button>
        </RoleGate>
      </div>
      {warnings.length > 0 ? (
        <div
          className="border-line bg-lagging-soft flex max-w-2xl flex-col gap-1 rounded-md border px-3 py-2 text-sm"
          role="status"
        >
          {warnings.map((w) => (
            <p key={w}>{w}</p>
          ))}
        </div>
      ) : null}
      <ConfirmDialog
        confirmLabel={copy?.label ?? "Confirm"}
        confirmText={action === "discard-all" ? pipeline : undefined}
        description={copy?.description}
        error={run.error ? problemText(run.error) : undefined}
        onConfirm={confirm}
        onOpenChange={close}
        open={action !== null}
        pending={run.isPending}
        title={copy?.title ?? ""}
        tone={copy?.danger ? "danger" : "default"}
      />
    </div>
  );
}

const DONE: Record<Action, (n: number) => string> = {
  retry: (n) => `Retried ${plural(n)}`,
  "retry-all": (n) => `Retried ${plural(n)}`,
  skip: (n) => `Skipped ${plural(n)}`,
  discard: (n) => `Discarded ${plural(n)}`,
  "discard-all": (n) => `Discarded ${plural(n)}`,
};

function retried(r: { retried: number; warnings: string[] }) {
  return { count: r.retried, warnings: r.warnings };
}

function describe(
  action: Action,
  selected: number,
  dead: number,
  parked: number,
  asOf: number
) {
  switch (action) {
    case "retry":
      return {
        label: "Retry",
        title: "Retry selected changes?",
        description: `Retries ${plural(selected)} now, with attempts reset.`,
        danger: false,
      };
    case "retry-all":
      return {
        label: "Retry",
        title: "Retry all dead changes?",
        description: `Retries every dead change in this pipeline (${dead} as of ${time(asOf)}), with attempts reset. Retried dead changes can be delivered out of order.`,
        danger: false,
      };
    case "skip":
      return {
        label: "Skip",
        title: "Skip selected changes?",
        description: `Drops ${plural(selected)} without delivering, leaving a tombstone for each.`,
        danger: true,
      };
    case "discard":
      return {
        label: "Discard",
        title: "Discard selected changes?",
        description: `Deletes ${plural(selected)}, leaving a tombstone for each. This cannot be undone.`,
        danger: true,
      };
    default:
      return {
        label: "Discard all",
        title: "Discard everything parked?",
        description: `Deletes every change parked in this pipeline (${parked} as of ${time(asOf)}), retrying ones included, leaving a tombstone for each. This cannot be undone.`,
        danger: true,
      };
  }
}

function time(at: number): string {
  return new Date(at).toLocaleTimeString("en-GB");
}
