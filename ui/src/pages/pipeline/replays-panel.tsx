import { useQuery } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { useCallback, useState } from "react";
import { Button } from "../../components/ui/button";
import { Card } from "../../components/ui/card";
import { JobStateBadge } from "../../components/ui/job-state";
import { RoleGate } from "../../components/ui/role-gate";
import { Stamp } from "../../components/ui/stamp";
import {
  CancelButton,
  CancelDialog,
  ReplayProgress,
  targetText,
  WaitingLabel,
} from "../replays/parts";
import { isOpen, replaysQuery } from "../replays/queries";
import { StartReplayDialog } from "../replays/start-dialog";

/** How many ended replays the panel shows beside the open ones. */
const RECENT = 3;

/** The open and most recent replays of one pipeline, with a start button. */
export function ReplaysPanel({ pipeline }: { pipeline: string }) {
  const q = useQuery(replaysQuery(pipeline));
  const [starting, setStarting] = useState(false);
  const [cancelling, setCancelling] = useState<string | null>(null);
  const closeCancel = useCallback(
    (closed: string) =>
      setCancelling((asked) => (asked === closed ? null : asked)),
    []
  );
  const openStart = useCallback(() => setStarting(true), []);
  const closeStart = useCallback(() => setStarting(false), []);
  const all = q.data ?? [];
  const recent = new Set(all.filter((r) => !isOpen(r)).slice(0, RECENT));
  const rows = all.filter((r) => isOpen(r) || recent.has(r));
  return (
    <Card
      actions={
        <RoleGate mode="hide" op="POST /api/v1/pipelines/{pipeline}/replays">
          <Button onClick={openStart} size="sm">
            Start replay
          </Button>
        </RoleGate>
      }
      title="Replays"
    >
      <div className="flex flex-col gap-3 text-sm">
        {q.isError && !q.data ? (
          <p className="text-failing" role="alert">
            Could not load the replays.
          </p>
        ) : null}
        {q.isError && q.data ? (
          <p className="text-failing" role="alert">
            Could not refresh the replays; showing them as last read.
          </p>
        ) : null}
        {q.data && rows.length === 0 ? (
          <p className="text-muted">No replays of this pipeline.</p>
        ) : null}
        {rows.length > 0 ? (
          <ul className="flex flex-col gap-3">
            {rows.map((r) => (
              <li className="flex flex-wrap items-center gap-3" key={r.id}>
                <Link
                  className="text-accent font-mono underline"
                  params={{ replay: r.id }}
                  to="/replays/$replay"
                >
                  {r.id}
                </Link>
                <JobStateBadge state={r.state} />
                <WaitingLabel replay={r} />
                <span className="text-muted">to {targetText(r)}</span>
                <span className="text-faint">
                  <Stamp iso={r.created_at} />
                </span>
                {isOpen(r) ? <ReplayProgress replay={r} /> : null}
                {r.warning ? (
                  <span className="text-lagging order-last w-full text-xs break-words">
                    {r.warning}
                  </span>
                ) : null}
                <span className="ml-auto">
                  <CancelButton onAsk={setCancelling} replay={r} />
                </span>
              </li>
            ))}
          </ul>
        ) : null}
        <Link
          className="text-accent self-start underline"
          search={{ pipeline }}
          to="/replays"
        >
          All replays
        </Link>
      </div>
      {cancelling ? (
        <CancelDialog id={cancelling} key={cancelling} onClose={closeCancel} />
      ) : null}
      {starting ? (
        <StartReplayDialog initialPipeline={pipeline} onClose={closeStart} />
      ) : null}
    </Card>
  );
}
