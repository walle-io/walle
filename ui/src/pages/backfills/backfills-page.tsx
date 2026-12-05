import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { DatabaseZap } from "lucide-react";
import type { ChangeEvent } from "react";
import { useCallback, useState } from "react";
import { api, unwrap } from "../../api/client";
import { sourcesQuery } from "../../app/queries";
import { Button } from "../../components/ui/button";
import { Card } from "../../components/ui/card";
import { EmptyState } from "../../components/ui/empty-state";
import { RoleGate } from "../../components/ui/role-gate";
import { Skeleton } from "../../components/ui/skeleton";
import { Table, TBody, THead, Th, Tr } from "../../components/ui/table";
import { BackfillRow } from "./backfill-row";
import { StartBackfillDialog } from "./start-backfill-dialog";
import type { BackfillStateFilter } from "./states";
import { BACKFILL_STATES } from "./states";
import { ThrottleBadge } from "./throttle-badge";

const FIELD =
  "border-line-strong bg-surface h-8 rounded-md border px-2 text-base";

/** Backfills of every source: filters in the URL, polled every 10 s (D20), start and cancel. */
export function BackfillsPage({
  source,
  state,
}: {
  source?: string;
  state?: BackfillStateFilter;
}) {
  const navigate = useNavigate();
  const [starting, setStarting] = useState(false);
  const sources = useQuery(sourcesQuery).data;
  const q = useQuery({
    queryKey: ["backfills", source ?? null, state ?? null],
    queryFn: async () =>
      unwrap(
        await api.GET("/api/v1/backfills", {
          params: {
            query: { source, state: state ? [state] : undefined },
          },
        })
      ),
    refetchInterval: 10_000,
  });

  const filter = useCallback(
    (next: { source?: string; state?: BackfillStateFilter }) =>
      navigate({ to: "/backfills", search: next }),
    [navigate]
  );
  const pickSource = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      filter({ source: event.target.value || undefined, state }),
    [filter, state]
  );
  const pickState = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      filter({
        source,
        state: (event.target.value || undefined) as
          | BackfillStateFilter
          | undefined,
      }),
    [filter, source]
  );
  const throttles = (sources ?? []).filter(
    (s) => s.backfill_throttle && (!source || s.id === source)
  );
  const openStart = useCallback(() => setStarting(true), []);
  const closeStart = useCallback(() => setStarting(false), []);

  let body = (
    <div aria-busy="true" className="flex flex-col gap-2 p-4">
      <Skeleton className="h-9" />
      <Skeleton className="h-9" />
    </div>
  );
  if (q.data) {
    body =
      q.data.length === 0 ? (
        <EmptyState className="m-4" icon={DatabaseZap} title="No backfills">
          A backfill copies a table's current rows to the pipelines of its
          source. Start one to seed a new sink or re-send a table.
        </EmptyState>
      ) : (
        <Table>
          <THead>
            <Tr>
              <Th>Backfill</Th>
              <Th>Table</Th>
              <Th>State</Th>
              <Th>Progress</Th>
              <Th>Filter</Th>
              <Th>Pipelines</Th>
              <Th>Created</Th>
              <Th>Finished</Th>
              <Th>
                <span className="sr-only">Actions</span>
              </Th>
            </Tr>
          </THead>
          <TBody>
            {q.data.map((b) => (
              <BackfillRow backfill={b} key={b.id} />
            ))}
          </TBody>
        </Table>
      );
  } else if (q.isError) {
    body = (
      <p className="text-failing p-4 text-sm" role="alert">
        Could not load backfills. Retrying every 10 s.
      </p>
    );
  }

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <h1 className="text-2xl font-semibold">Backfills</h1>
        <RoleGate mode="disable" op="POST /api/v1/backfills">
          <Button onClick={openStart} variant="primary">
            Start backfill
          </Button>
        </RoleGate>
      </div>
      <p className="text-muted max-w-prose text-sm">
        Backfills are copied by the reader of their source. It picks up a new
        backfill, or a cancel, within its poll interval (about a second), and
        this list refreshes every 10 s.
      </p>
      <div className="flex flex-wrap items-end gap-3">
        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor="backfills-source">
            Source
          </label>
          <select
            className={FIELD}
            id="backfills-source"
            onChange={pickSource}
            value={source ?? ""}
          >
            <option value="">All</option>
            {source && !sources?.some((s) => s.id === source) ? (
              <option value={source}>{source}</option>
            ) : null}
            {(sources ?? []).map((s) => (
              <option key={s.id} value={s.id}>
                {s.id}
              </option>
            ))}
          </select>
        </div>
        <div className="flex flex-col gap-1">
          <label className="text-muted text-sm" htmlFor="backfills-state">
            State
          </label>
          <select
            className={FIELD}
            id="backfills-state"
            onChange={pickState}
            value={state ?? ""}
          >
            <option value="">All</option>
            {BACKFILL_STATES.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>
        </div>
      </div>
      {throttles.length > 0 ? (
        <ul
          aria-label="Backfill throttle"
          className="flex flex-col gap-1.5 text-sm"
        >
          {throttles.map((s) =>
            s.backfill_throttle ? (
              <li className="flex flex-wrap items-center gap-2" key={s.id}>
                <span className="font-mono">{s.id}</span>
                <ThrottleBadge throttle={s.backfill_throttle} />
              </li>
            ) : null
          )}
        </ul>
      ) : null}
      <Card bodyClassName="p-0 md:p-0" title="Backfills">
        {body}
      </Card>
      {starting ? (
        <StartBackfillDialog initialSource={source} onClose={closeStart} />
      ) : null}
    </div>
  );
}
