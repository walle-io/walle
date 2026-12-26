import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";
import { useCallback, useState } from "react";
import { ApiProblem } from "../../api/client";
import { ErrorView } from "../../app/error-view";
import { NotFoundBody } from "../../app/not-found";
import { hasDataRead } from "../../auth/can";
import { useMe } from "../../auth/me";
import { Card } from "../../components/ui/card";
import { formatBytes, formatNumber } from "../../components/ui/format";
import { JobStateBadge } from "../../components/ui/job-state";
import { Skeleton } from "../../components/ui/skeleton";
import { Stamp } from "../../components/ui/stamp";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";
import {
  CancelButton,
  CancelDialog,
  NeedsDataRead,
  ReplayCounters,
  ReplayProgress,
  targetText,
} from "./parts";
import type { ReplayView } from "./queries";
import { replayQuery } from "./queries";

function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex min-w-0 flex-col gap-0.5">
      <dt className="text-muted text-sm">{label}</dt>
      <dd className="min-w-0 text-base break-words">{children}</dd>
    </div>
  );
}

function Facts({ children }: { children: ReactNode }) {
  return <dl className="grid gap-x-6 gap-y-3 sm:grid-cols-2">{children}</dl>;
}

/** One value of a key: a `timetz` is an object, shown as its JSON. */
function valueText(value: unknown): string {
  if (value === null) {
    return "NULL";
  }
  return typeof value === "object" ? JSON.stringify(value) : String(value);
}

const keyText = (key: Record<string, unknown>) =>
  Object.entries(key)
    .map(([column, value]) => `${column}=${valueText(value)}`)
    .join(", ");

/** The selected keys: row data, so absent without `data:read`. */
function Keys({ replay: r }: { replay: ReplayView }) {
  const dataRead = hasDataRead(useMe().data);
  if (typeof r.keys === "string") {
    return r.keys;
  }
  if (r.key_count === 0) {
    return <span className="text-faint">every key</span>;
  }
  const count =
    r.key_count === null
      ? "Keys"
      : `${formatNumber(r.key_count)} key${r.key_count === 1 ? "" : "s"}`;
  if (!(Array.isArray(r.keys) && r.keys.length > 0)) {
    return (
      <span className="flex flex-wrap items-center gap-2">
        {count}
        {dataRead ? null : <NeedsDataRead />}
      </span>
    );
  }
  return (
    <ul className="max-h-40 overflow-y-auto font-mono text-sm">
      {(r.keys as Record<string, unknown>[]).map((key) => (
        <li key={keyText(key)}>{keyText(key)}</li>
      ))}
    </ul>
  );
}

/** Why it does not move, since when, and how often that was tried. */
function Waiting({
  waiting: w,
}: {
  waiting: NonNullable<ReplayView["waiting"]>;
}) {
  return (
    <div className="border-line bg-lagging-soft flex flex-col gap-1 rounded-md border px-3 py-2 text-sm">
      <p>
        <strong>It waits:</strong> {w.message}
      </p>
      <p className="text-muted">
        Since <Stamp iso={w.since} />
        {w.attempts === null
          ? ""
          : `, ${formatNumber(w.attempts)} attempt${w.attempts === 1 ? "" : "s"} in a row`}
      </p>
    </div>
  );
}

function Failure({ error }: { error: NonNullable<ReplayView["error"]> }) {
  const at = error.partition !== null && error.partition !== undefined;
  return (
    <Card title="Error">
      <div className="flex flex-col items-start gap-2 text-sm">
        {error.message ? (
          <p className="text-failing break-all">{error.message}</p>
        ) : (
          <NeedsDataRead />
        )}
        {at ? (
          <p>
            Partition {error.partition}, offset {error.offset}
          </p>
        ) : null}
      </div>
    </Card>
  );
}

function Selection({ replay: r }: { replay: ReplayView }) {
  return (
    <Card title="Selection">
      <Facts>
        {r.selection.kind === "time" ? (
          <>
            <Fact label="Appended since">
              <time dateTime={r.selection.since}>{r.selection.since}</time>
            </Fact>
            <Fact label="Until (not included)">
              <time dateTime={r.selection.until}>{r.selection.until}</time>
            </Fact>
          </>
        ) : (
          <Fact label="Chosen by">offset ranges</Fact>
        )}
        <Fact label="Tables">
          {r.tables.length > 0 ? (
            <span className="font-mono">{r.tables.join(", ")}</span>
          ) : (
            <span className="text-faint">every table of the pipeline</span>
          )}
        </Fact>
        <Fact label="Keys">
          <Keys replay={r} />
        </Fact>
      </Facts>
    </Card>
  );
}

const offset = (value: number | null) =>
  value === null ? "unknown" : formatNumber(value);

function Ranges({ replay: r }: { replay: ReplayView }) {
  return (
    <Card bodyClassName="p-0 md:p-0" title="Ranges">
      <Table aria-label="Ranges">
        <THead>
          <Tr>
            <Th>Partition</Th>
            <Th>From</Th>
            <Th>To (not included)</Th>
            <Th>Next to deliver</Th>
          </Tr>
        </THead>
        <TBody>
          {r.ranges.map((x) => (
            <Tr key={x.partition}>
              <Td label="Partition" numeric>
                {x.partition}
              </Td>
              <Td label="From" numeric>
                {formatNumber(x.from)}
              </Td>
              <Td label="To (not included)" numeric>
                {formatNumber(x.to)}
              </Td>
              <Td label="Next to deliver" numeric>
                {offset(x.cursor)}
              </Td>
            </Tr>
          ))}
        </TBody>
      </Table>
    </Card>
  );
}

/** Where the changes are that may not have reached the target, for a new replay of them. */
function Undelivered({ replay: r }: { replay: ReplayView }) {
  return (
    <Card bodyClassName="p-0 md:p-0" title="Undelivered">
      <p
        className="text-muted max-w-prose px-4 py-3 text-sm"
        data-testid="undelivered-advice"
      >
        Replay these offsets with the same target, tables and keys. If the
        target refused a change for good, fix the cause first, or the new replay
        fails at it again. The ranges can hold changes that did arrive: those
        are sent twice. This replay no longer keeps the entries, so start soon:
        once the log has deleted them they cannot be replayed.
      </p>
      <Table aria-label="Undelivered">
        <THead>
          <Tr>
            <Th>Partition</Th>
            <Th>From</Th>
            <Th>To (not included)</Th>
            <Th>Changes</Th>
          </Tr>
        </THead>
        <TBody>
          {r.undelivered_ranges.map((x) => (
            <Tr key={`${x.partition}:${x.from}`}>
              <Td label="Partition" numeric>
                {x.partition}
              </Td>
              <Td label="From" numeric>
                {formatNumber(x.from)}
              </Td>
              <Td label="To (not included)" numeric>
                {formatNumber(x.to)}
              </Td>
              <Td label="Changes" numeric>
                {formatNumber(x.changes)}
              </Td>
            </Tr>
          ))}
        </TBody>
      </Table>
    </Card>
  );
}

/** What the replay alone keeps from being trimmed. */
function held(r: ReplayView): string {
  if (r.held_entries === null || r.held_bytes === null) {
    return "unknown";
  }
  return `${formatNumber(r.held_entries)} entries, ${formatBytes(r.held_bytes)}`;
}

function Status({ replay: r }: { replay: ReplayView }) {
  return (
    <Card title="Status">
      <Facts>
        <Fact label="Progress">
          <ReplayProgress replay={r} />
        </Fact>
        <Fact label="Changes">
          <ReplayCounters replay={r} />
        </Fact>
        <Fact label="Target">
          {targetText(r.target)}
          <span className="text-muted block text-sm">
            {r.delivery ?? "no longer in the config"}
          </span>
        </Fact>
        <Fact label="Rate">
          {r.rate === null ? "no limit" : `${formatNumber(r.rate)} per second`}
        </Fact>
        <Fact label="Held in the log only for this replay">{held(r)}</Fact>
        <Fact label="Source">{r.source}</Fact>
        <Fact label="Started by">{r.created_by ?? "unknown"}</Fact>
        <Fact label="Started">
          <Stamp iso={r.created_at} />
        </Fact>
        <Fact label={r.finished_at ? "Finished" : "Updated"}>
          <Stamp iso={r.finished_at ?? r.updated_at} />
        </Fact>
      </Facts>
    </Card>
  );
}

/** One replay, polled while it is open. */
export function ReplayPage({ id }: { id: string }) {
  const q = useQuery(replayQuery(id));
  const retry = useCallback(() => q.refetch(), [q]);
  const [cancelling, setCancelling] = useState<string | null>(null);
  const closeCancel = useCallback(
    (closed: string) =>
      setCancelling((asked) => (asked === closed ? null : asked)),
    []
  );
  if (q.error instanceof ApiProblem && q.error.status === 404) {
    return <NotFoundBody className="flex flex-col gap-2 py-2" />;
  }
  if (q.isError && !q.data) {
    return <ErrorView error={q.error} reset={retry} />;
  }
  const r = q.data;
  if (!r) {
    return (
      <div aria-busy="true" className="flex flex-col gap-3">
        <h1 className="text-2xl font-semibold">{id}</h1>
        <Skeleton className="h-40" />
      </div>
    );
  }
  return (
    <div className="flex flex-col gap-4">
      <header className="flex flex-wrap items-center gap-x-3 gap-y-2">
        <h1 className="font-mono text-2xl font-semibold break-all">{r.id}</h1>
        <JobStateBadge state={r.state} />
        <Link
          className="text-accent text-sm underline"
          params={{ pipeline: r.pipeline }}
          search={{}}
          to="/pipelines/$pipeline"
        >
          {r.pipeline}
        </Link>
        <div className="ml-auto">
          <CancelButton onAsk={setCancelling} replay={r} />
        </div>
      </header>
      {q.isError ? (
        <p className="text-failing text-sm" role="alert">
          Could not refresh this replay; showing it as last read.
        </p>
      ) : null}
      {r.waiting ? <Waiting waiting={r.waiting} /> : null}
      {r.warning ? (
        <p className="border-line bg-lagging-soft rounded-md border px-3 py-2 text-sm">
          {r.warning}
        </p>
      ) : null}
      {r.error ? <Failure error={r.error} /> : null}
      {r.undelivered > 0 ? <Undelivered replay={r} /> : null}
      <Status replay={r} />
      <Selection replay={r} />
      <Ranges replay={r} />
      {cancelling ? (
        <CancelDialog id={cancelling} key={cancelling} onClose={closeCancel} />
      ) : null}
    </div>
  );
}
