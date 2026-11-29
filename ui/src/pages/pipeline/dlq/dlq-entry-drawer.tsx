import { useQuery } from "@tanstack/react-query";
import type { ReactNode } from "react";
import { api, unwrap } from "../../../api/client";
import { Dialog } from "../../../components/ui/dialog";
import { formatBytes } from "../../../components/ui/format";
import { JsonView } from "../../../components/ui/json-view";
import { Skeleton } from "../../../components/ui/skeleton";
import type { ParkedView } from "./dlq-table";

function Field({ name, children }: { name: string; children: ReactNode }) {
  return (
    <div className="flex flex-col gap-0.5">
      <dt className="text-muted text-sm">{name}</dt>
      <dd className="text-base break-words">{children}</dd>
    </div>
  );
}

/** One parked change. Key, last error and change come from the entry endpoint, and only with data:read. */
export function DlqEntryDrawer({
  pipeline,
  entry,
  dataRead,
  onClose,
}: {
  pipeline: string;
  entry: ParkedView;
  dataRead: boolean;
  onClose: () => void;
}) {
  const { id } = entry;
  const detail = useQuery({
    queryKey: ["dlq", pipeline, "entry", id],
    queryFn: async () =>
      unwrap(
        await api.GET("/api/v1/pipelines/{pipeline}/dlq/{id}", {
          params: { path: { pipeline, id } },
        })
      ),
    enabled: dataRead,
  });
  const full = detail.data;
  return (
    <Dialog
      onOpenChange={onClose}
      open
      placement="right"
      title={`Change ${id}`}
    >
      <dl className="flex flex-col gap-3">
        <Field name="Status">
          {entry.status}, {entry.attempts} attempts
        </Field>
        <Field name="Partition and offset">
          <span className="num">
            {entry.partition} / {entry.offset}
          </span>
        </Field>
        <Field name="Error kind">{entry.error_kind}</Field>
        <Field name="Error status">{entry.error_status ?? "none"}</Field>
        <Field name="Next attempt">{entry.next_attempt_at ?? "due now"}</Field>
        <Field name="Parked">{entry.created_at}</Field>
        <Field name="Size">{formatBytes(entry.bytes)}</Field>
      </dl>
      <div className="mt-4 flex flex-col gap-3">
        {dataRead ? null : (
          <p className="text-muted text-sm" role="note">
            Key, last error and change payload: needs data:read.
          </p>
        )}
        {dataRead && detail.isPending ? <Skeleton className="h-24" /> : null}
        {dataRead && detail.isError ? (
          <p className="text-failing text-sm" role="alert">
            Could not load the change.
          </p>
        ) : null}
        {full ? (
          <>
            <dl className="flex flex-col gap-3">
              <Field name="Key">
                <code>{full.key ?? "none"}</code>
              </Field>
              <Field name="Last error">
                {full.last_error ? (
                  <pre className="bg-sunken border-line rounded-md border p-2 text-sm whitespace-pre-wrap">
                    {full.last_error}
                  </pre>
                ) : (
                  "none"
                )}
              </Field>
            </dl>
            <JsonView label="Change payload" value={full.change} />
          </>
        ) : null}
      </div>
    </Dialog>
  );
}
