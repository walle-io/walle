import { useQuery } from "@tanstack/react-query";
import { Link, useNavigate } from "@tanstack/react-router";
import { History } from "lucide-react";
import type { ChangeEvent } from "react";
import { useCallback, useState } from "react";
import { ApiProblem } from "../../api/client";
import { pipelinesQuery } from "../../app/queries";
import { Button } from "../../components/ui/button";
import { Card } from "../../components/ui/card";
import { EmptyState } from "../../components/ui/empty-state";
import { JobStateBadge } from "../../components/ui/job-state";
import { RoleGate } from "../../components/ui/role-gate";
import { Skeleton } from "../../components/ui/skeleton";
import { Stamp } from "../../components/ui/stamp";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";
import { FIELD, LABEL } from "./fields";
import {
  CancelButton,
  CancelDialog,
  ReplayCounters,
  ReplayProgress,
  targetText,
  WaitingLabel,
} from "./parts";
import type { ReplayState, ReplayView } from "./queries";
import { REPLAY_STATES, replaysQuery } from "./queries";
import { StartReplayDialog } from "./start-dialog";

function Row({
  replay: r,
  onCancel,
}: {
  replay: ReplayView;
  onCancel: (id: string) => void;
}) {
  return (
    <Tr>
      <Td label="Replay">
        <div className="flex flex-col py-1">
          <Link
            className="text-accent font-mono whitespace-nowrap underline"
            params={{ replay: r.id }}
            to="/replays/$replay"
          >
            {r.id}
          </Link>
          <span className="text-muted text-xs">
            {r.pipeline} to {targetText(r.target)}
          </span>
        </div>
      </Td>
      <Td label="State">
        <div className="flex flex-col items-start gap-1 py-1">
          <JobStateBadge state={r.state} />
          <WaitingLabel replay={r} />
          {r.warning ? (
            <span className="text-lagging max-w-72 text-xs break-words">
              {r.warning}
            </span>
          ) : null}
        </div>
      </Td>
      <Td label="Progress">
        <div className="flex flex-col gap-1 py-1">
          <ReplayProgress replay={r} />
          <span className="text-faint text-xs">
            <ReplayCounters replay={r} />
          </span>
        </div>
      </Td>
      <Td label="Times">
        <div className="flex flex-col whitespace-nowrap">
          <span>
            created <Stamp iso={r.created_at} />
          </span>
          <span className="text-faint text-xs">
            {r.finished_at ? "finished" : "updated"}{" "}
            <Stamp iso={r.finished_at ?? r.updated_at} />
          </span>
        </div>
      </Td>
      <Td className="text-right">
        <CancelButton onAsk={onCancel} replay={r} />
      </Td>
    </Tr>
  );
}

/** What a replay is, and what it needs beforehand. */
function NoReplays() {
  return (
    <EmptyState className="m-4" icon={History} title="No replays">
      A replay sends entries of walle's log to the sink again: a time range or
      offset ranges, optionally only some tables or keys. The entries have to
      still be there, so set <code>log.retention.keep</code> before the changes
      you may want to replay are delivered: at 0, the default, delivered entries
      are deleted at once.
    </EmptyState>
  );
}

/** Replays of every pipeline, newest first: filters in the URL, open ones polled, start and cancel. */
export function ReplaysPage({
  pipeline,
  state,
}: {
  pipeline?: string;
  state?: ReplayState;
}) {
  const navigate = useNavigate();
  const [starting, setStarting] = useState(false);
  const [cancelling, setCancelling] = useState<string | null>(null);
  const closeCancel = useCallback(
    (closed: string) =>
      setCancelling((asked) => (asked === closed ? null : asked)),
    []
  );
  const pipelines = useQuery(pipelinesQuery).data;
  const q = useQuery(replaysQuery(pipeline, state));

  const filter = useCallback(
    (next: { pipeline?: string; state?: ReplayState }) =>
      navigate({ to: "/replays", search: next }),
    [navigate]
  );
  const pickPipeline = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      filter({ pipeline: event.target.value || undefined, state }),
    [filter, state]
  );
  const pickState = useCallback(
    (event: ChangeEvent<HTMLSelectElement>) =>
      filter({
        pipeline,
        state: (event.target.value || undefined) as ReplayState | undefined,
      }),
    [filter, pipeline]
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
    if (q.data.length > 0) {
      body = (
        <Table>
          <THead>
            <Tr>
              <Th>Replay</Th>
              <Th>State</Th>
              <Th>Progress and changes</Th>
              <Th>Times</Th>
              <Th>
                <span className="sr-only">Actions</span>
              </Th>
            </Tr>
          </THead>
          <TBody>
            {q.data.map((r) => (
              <Row key={r.id} onCancel={setCancelling} replay={r} />
            ))}
          </TBody>
        </Table>
      );
    } else if (pipeline || state) {
      body = (
        <p className="text-muted p-4 text-sm">
          No replay matches these filters.
        </p>
      );
    } else {
      body = <NoReplays />;
    }
  } else if (
    pipeline &&
    q.error instanceof ApiProblem &&
    q.error.status === 404
  ) {
    body = (
      <p className="text-failing p-4 text-sm" role="alert">
        No pipeline has the id "{pipeline}".
      </p>
    );
  } else if (q.isError) {
    body = (
      <p className="text-failing p-4 text-sm" role="alert">
        Could not load replays. Retrying every 10 s.
      </p>
    );
  }

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <h1 className="text-2xl font-semibold">Replays</h1>
        <RoleGate mode="hide" op="POST /api/v1/pipelines/{pipeline}/replays">
          <Button onClick={openStart} variant="primary">
            Start replay
          </Button>
        </RoleGate>
      </div>
      <p className="text-muted max-w-prose text-sm">
        A replay delivers changes from walle's log again, beside live delivery.
        Open replays refresh every few seconds.
      </p>
      <div className="flex flex-wrap items-end gap-3">
        <div className="flex flex-col gap-1">
          <label className={LABEL} htmlFor="replays-pipeline">
            Pipeline
          </label>
          <select
            className={FIELD}
            id="replays-pipeline"
            onChange={pickPipeline}
            value={pipeline ?? ""}
          >
            <option value="">All</option>
            {pipeline && !pipelines?.some((p) => p.id === pipeline) ? (
              <option value={pipeline}>{pipeline}</option>
            ) : null}
            {(pipelines ?? []).map((p) => (
              <option key={p.id} value={p.id}>
                {p.id}
              </option>
            ))}
          </select>
        </div>
        <div className="flex flex-col gap-1">
          <label className={LABEL} htmlFor="replays-state">
            State
          </label>
          <select
            className={FIELD}
            id="replays-state"
            onChange={pickState}
            value={state ?? ""}
          >
            <option value="">All</option>
            {REPLAY_STATES.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>
        </div>
      </div>
      {q.isError && q.data ? (
        <p className="text-failing text-sm" role="alert">
          Could not refresh the replays; showing them as last read.
        </p>
      ) : null}
      <Card bodyClassName="p-0 md:p-0" title="Replays">
        {body}
      </Card>
      {cancelling ? (
        <CancelDialog id={cancelling} key={cancelling} onClose={closeCancel} />
      ) : null}
      {starting ? (
        <StartReplayDialog initialPipeline={pipeline} onClose={closeStart} />
      ) : null}
    </div>
  );
}
