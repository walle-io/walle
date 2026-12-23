import { useQuery } from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { useCallback } from "react";
import { ApiProblem } from "../../api/client";
import { ErrorView } from "../../app/error-view";
import { NotFoundBody } from "../../app/not-found";
import { pipelineQuery } from "../../app/queries";
import type { DlqStatus, PipelineTab } from "../../app/router";
import { can, hasDataRead } from "../../auth/can";
import { useMe } from "../../auth/me";
import { Badge, pipelineStatus, StatusBadge } from "../../components/ui/badge";
import { Skeleton } from "../../components/ui/skeleton";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "../../components/ui/tabs";
import { AssignmentTable } from "./assignment-table";
import { BacklogPanel } from "./backlog-panel";
import { DiscardsTable } from "./discards-table";
import { DlqTab } from "./dlq/dlq-tab";
import { LagTable } from "./lag-table";
import { PauseControl } from "./pause-control";
import { PauseObserved } from "./pause-observed";
import { PipelineConfig } from "./pipeline-config";
import { ReplaysPanel } from "./replays-panel";
import { TailTab } from "./tail/tail-tab";
import { TryTab } from "./try/try-tab";
import { WorkersTable } from "./workers-table";

/** One pipeline: configuration, workers, lag, pause and resume, and the DLQ and tail tabs. */
export function PipelinePage({
  id,
  tab = "overview",
  status,
  partition,
}: {
  id: string;
  partition?: number;
  status?: DlqStatus;
  tab?: PipelineTab;
}) {
  const q = useQuery(pipelineQuery(id));
  const me = useMe().data;
  const navigate = useNavigate();
  const canTail = hasDataRead(me);
  const canTry = can(me, "POST /api/v1/pipelines/{pipeline}/dry-run");
  // `?tab=tail` or `?tab=try` can be typed by hand: without the permission it is the overview.
  const hidden = (tab === "tail" && !canTail) || (tab === "try" && !canTry);
  const active: PipelineTab = hidden ? "overview" : tab;
  const select = useCallback(
    (value: string) =>
      navigate({
        to: "/pipelines/$pipeline",
        params: { pipeline: id },
        search:
          value === "dlq" || value === "tail" || value === "try"
            ? { tab: value }
            : {},
      }),
    [navigate, id]
  );
  const retry = useCallback(() => q.refetch(), [q]);

  if (q.error instanceof ApiProblem && q.error.status === 404) {
    return <NotFoundBody className="flex flex-col gap-2 py-2" />;
  }
  if (q.isError) {
    return <ErrorView error={q.error} reset={retry} />;
  }
  const p = q.data;
  if (!p) {
    return (
      <div aria-busy="true" className="flex flex-col gap-3">
        <h1 className="text-2xl font-semibold">{id}</h1>
        <Skeleton className="h-9" />
        <Skeleton className="h-40" />
      </div>
    );
  }

  return (
    <div className="flex flex-col gap-4">
      <header className="flex flex-wrap items-center gap-x-3 gap-y-2">
        <h1 className="text-2xl font-semibold">{p.id}</h1>
        <StatusBadge label={p.state} status={pipelineStatus(p.state)} />
        <Badge>{p.source}</Badge>
      </header>
      <PauseControl pipeline={p} />
      <PauseObserved
        observed={p.paused.observed}
        requested={p.paused.requested}
      />
      <Tabs onValueChange={select} value={active}>
        <TabsList aria-label="Pipeline views">
          <TabsTrigger value="overview">Overview</TabsTrigger>
          <TabsTrigger value="dlq">DLQ</TabsTrigger>
          {canTail ? <TabsTrigger value="tail">Tail</TabsTrigger> : null}
          {canTry ? <TabsTrigger value="try">Try</TabsTrigger> : null}
        </TabsList>
        <TabsContent value="overview">
          <div className="grid gap-4 lg:grid-cols-2">
            <PipelineConfig pipeline={p} />
            <div className="flex flex-col gap-4">
              <WorkersTable workers={p.workers} />
              <AssignmentTable assignment={p.assignment} />
              <LagTable lag={p.lag} paused={p.state === "paused"} />
              <BacklogPanel backlog={p.backlog} />
            </div>
          </div>
          <div className="mt-4">
            <ReplaysPanel pipeline={p.id} />
          </div>
          <div className="mt-4">
            <DiscardsTable pipeline={p.id} />
          </div>
        </TabsContent>
        <TabsContent value="dlq">
          <DlqTab partition={partition} pipeline={p} status={status} />
        </TabsContent>
        {canTail ? (
          <TabsContent value="tail">
            <TailTab pipeline={p.id} />
          </TabsContent>
        ) : null}
        {canTry ? (
          <TabsContent value="try">
            <TryTab pipeline={p.id} />
          </TabsContent>
        ) : null}
      </Tabs>
    </div>
  );
}
