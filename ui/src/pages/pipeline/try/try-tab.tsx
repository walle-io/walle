import { useMutation } from "@tanstack/react-query";
import { Download } from "lucide-react";
import { useCallback, useState } from "react";
import { api, unwrap } from "../../../api/client";
import { can } from "../../../auth/can";
import { useMe } from "../../../auth/me";
import { Button } from "../../../components/ui/button";
import { ConfirmDialog } from "../../../components/ui/confirm-dialog";
import { EmptyState } from "../../../components/ui/empty-state";
import type { SamplesFile } from "../../../lib/samples";
import { fetchSamples, saveBlob } from "../../../lib/samples";
import { TryForm } from "./try-form";
import { INITIAL_FIELDS, toParams } from "./try-params";
import { TryResults } from "./try-results";

function problemText(error: unknown): string {
  return error instanceof Error ? error.message : "Request failed";
}

/**
 * Dry-runs a pipeline's transforms on its recent changes (operator and data:read), and exports
 * the same changes for the Python test helpers. A partial export is saved only once confirmed;
 * an empty one is not saved at all, so it cannot replace a fixture.
 */
export function TryTab({ pipeline }: { pipeline: string }) {
  const me = useMe().data;
  const [fields, setFields] = useState(INITIAL_FIELDS);
  const [partial, setPartial] = useState<SamplesFile | null>(null);
  // Why the last download had nothing to save ("" without a hint); null when it had something.
  const [nothing, setNothing] = useState<string | null>(null);
  const canRun = can(me, "POST /api/v1/pipelines/{pipeline}/dry-run");
  const canExport = can(me, "GET /api/v1/pipelines/{pipeline}/samples");
  const filename = `${pipeline}-samples.jsonl`;

  const run = useMutation({
    mutationFn: async () => {
      const { limit, table, op, wait_ms } = toParams(fields);
      return unwrap(
        await api.POST("/api/v1/pipelines/{pipeline}/dry-run", {
          params: { path: { pipeline } },
          body: { limit, table, op, wait_ms },
        })
      );
    },
  });
  const download = useMutation({
    mutationFn: () => fetchSamples(pipeline, toParams(fields)),
    onSuccess: (file) => {
      if (file.blob.size === 0) {
        const skipped =
          file.skipped > 0
            ? `${file.skipped} change${file.skipped === 1 ? "" : "s"} skipped${file.skippedReason ? ` (${file.skippedReason})` : ""}`
            : "";
        setNothing([skipped, file.hint].filter(Boolean).join(". "));
      } else if (file.skipped > 0) {
        setPartial(file);
      } else {
        saveBlob(file.blob, filename);
      }
    },
  });

  const { mutate: startRun, reset: resetRun } = run;
  const { mutate: startDownload, reset: resetDownload } = download;
  const savePartial = useCallback(() => {
    if (partial) {
      saveBlob(partial.blob, filename);
    }
    setPartial(null);
  }, [partial, filename]);
  const closePartial = useCallback(() => setPartial(null), []);
  // Only the latest request's error is shown: starting one clears the other's.
  const onRun = useCallback(() => {
    resetDownload();
    setNothing(null);
    startRun();
  }, [startRun, resetDownload]);
  const onDownload = useCallback(() => {
    resetRun();
    setNothing(null);
    startDownload();
  }, [startDownload, resetRun]);

  if (!canRun) {
    return (
      <EmptyState title="Trying a pipeline needs the operator role and data:read">
        A dry run executes the pipeline's functions and shows row contents.
      </EmptyState>
    );
  }
  const error = run.error ?? download.error;
  return (
    <div className="flex flex-col gap-3">
      <p className="text-muted text-sm">
        Runs the pipeline's transforms on recent changes without delivering,
        parking or committing anything.
      </p>
      <div className="flex flex-wrap items-end gap-3">
        <TryForm
          fields={fields}
          onChange={setFields}
          onRun={onRun}
          running={run.isPending}
        />
        {canExport ? (
          <Button disabled={download.isPending} onClick={onDownload}>
            <Download aria-hidden="true" className="size-4" />
            Download for pytest
          </Button>
        ) : null}
      </div>
      {canExport ? (
        <p className="text-muted text-sm">
          The download holds the same changes oldest first, as the input of
          walle.testing.load_changes.
        </p>
      ) : null}
      {nothing === null ? null : (
        <p className="text-muted text-sm" role="status">
          {nothing ? `Nothing to download: ${nothing}` : "Nothing to download."}
        </p>
      )}
      {error ? (
        <p className="text-failing text-sm" role="alert">
          {problemText(error)}
        </p>
      ) : null}
      {run.data ? <TryResults result={run.data} /> : null}
      <ConfirmDialog
        confirmLabel="Save partial file"
        description={
          partial
            ? `${partial.skipped} change${partial.skipped === 1 ? "" : "s"} skipped${partial.skippedReason ? `: ${partial.skippedReason}` : ""}. The file holds only the changes that could be exported.`
            : undefined
        }
        onConfirm={savePartial}
        onOpenChange={closePartial}
        open={partial !== null}
        title="Save a partial file?"
      />
    </div>
  );
}
