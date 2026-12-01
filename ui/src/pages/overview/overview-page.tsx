import { useQuery } from "@tanstack/react-query";
import { Database, Workflow } from "lucide-react";
import { useEffect } from "react";
import {
  clusterQuery,
  instancesQuery,
  logQuery,
  pipelinesQuery,
  sourcesQuery,
} from "../../app/queries";
import { Card } from "../../components/ui/card";
import { EmptyState } from "../../components/ui/empty-state";
import { Skeleton } from "../../components/ui/skeleton";
import { Table, TBody, THead, Th, Tr } from "../../components/ui/table";
import { ClusterCard } from "./cluster-card";
import { InstancesPanel } from "./instances-panel";
import { LogCard } from "./log-card";
import { PipelineRow } from "./pipeline-row";
import { SourceCard } from "./source-card";
import { pruneRateHistory } from "./use-rate-history";

function Failed({ what }: { what: string }) {
  return (
    <p className="text-failing text-sm" role="alert">
      Could not load {what}. Retrying every 5 s.
    </p>
  );
}

function Loading() {
  return (
    <div aria-busy="true" className="flex flex-col gap-2">
      <Skeleton className="h-9" />
      <Skeleton className="h-9" />
    </div>
  );
}

function PipelinesSection() {
  const q = useQuery(pipelinesQuery);
  useEffect(() => {
    if (q.data) {
      pruneRateHistory(
        q.data.map((p) => `pipeline:${p.id}`),
        "pipeline:"
      );
    }
  }, [q.data]);
  let body = <Loading />;
  if (q.data) {
    body =
      q.data.length === 0 ? (
        <EmptyState icon={Workflow} title="No pipelines configured">
          Pipelines come from the YAML config. Add one and reload walle.
        </EmptyState>
      ) : (
        <Table>
          <THead>
            <Tr>
              <Th>Pipeline</Th>
              <Th>State</Th>
              <Th>Lag</Th>
              <Th>Delivered</Th>
              <Th>History</Th>
              <Th>Parked</Th>
            </Tr>
          </THead>
          <TBody>
            {q.data.map((p) => (
              <PipelineRow key={p.id} pipeline={p} stamp={q.dataUpdatedAt} />
            ))}
          </TBody>
        </Table>
      );
  } else if (q.isError) {
    body = <Failed what="pipelines" />;
  }
  return (
    <Card bodyClassName="p-0 md:p-0" title="Pipelines">
      {body}
    </Card>
  );
}

function SourcesSection() {
  const q = useQuery(sourcesQuery);
  useEffect(() => {
    if (q.data) {
      pruneRateHistory(
        q.data.map((s) => `source:${s.id}`),
        "source:"
      );
    }
  }, [q.data]);
  let body = <Loading />;
  if (q.data) {
    body =
      q.data.length === 0 ? (
        <EmptyState icon={Database} title="No sources configured">
          Sources come from the YAML config.
        </EmptyState>
      ) : (
        <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
          {q.data.map((s) => (
            <SourceCard key={s.id} source={s} stamp={q.dataUpdatedAt} />
          ))}
        </div>
      );
  } else if (q.isError) {
    body = <Failed what="sources" />;
  }
  return (
    <section aria-labelledby="overview-sources" className="flex flex-col gap-3">
      <h2 className="text-base font-semibold" id="overview-sources">
        Sources
      </h2>
      {body}
    </section>
  );
}

function InstancesSection() {
  const q = useQuery(instancesQuery);
  if (q.data) {
    return q.data.length === 0 ? null : <InstancesPanel instances={q.data} />;
  }
  return q.isError ? (
    <Card title="Instances">
      <Failed what="instances" />
    </Card>
  ) : null;
}

function ClusterSection() {
  const q = useQuery(clusterQuery);
  if (q.data) {
    return <ClusterCard cluster={q.data} />;
  }
  return q.isError ? (
    <Card title="Cluster">
      <Failed what="the cluster" />
    </Card>
  ) : null;
}

function LogSection() {
  const q = useQuery(logQuery);
  if (q.data) {
    return <LogCard log={q.data} />;
  }
  return q.isError ? (
    <Card title="Log">
      <Failed what="the log" />
    </Card>
  ) : null;
}

/** The landing page: pipelines with lag and throughput, sources, and the running instances. */
export function OverviewPage() {
  return (
    <div className="flex flex-col gap-6">
      <h1 className="text-2xl font-semibold">Overview</h1>
      <PipelinesSection />
      <LogSection />
      <SourcesSection />
      <InstancesSection />
      <ClusterSection />
    </div>
  );
}
