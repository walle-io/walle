import { queryOptions } from "@tanstack/react-query";
import { ApiProblem, api, unwrap } from "../api/client";

/** Every pipeline with its state, polled every 5 s while the tab is visible (D20). */
export const pipelinesQuery = queryOptions({
  queryKey: ["pipelines"],
  queryFn: async () => unwrap(await api.GET("/api/v1/pipelines")),
  refetchInterval: 5000,
});

/** Every source, polled every 5 s while the tab is visible (D20). */
export const sourcesQuery = queryOptions({
  queryKey: ["sources"],
  queryFn: async () => unwrap(await api.GET("/api/v1/sources")),
  refetchInterval: 5000,
});

/** Every walle instance with its heartbeat and config digest, polled every 5 s (D20). */
export const instancesQuery = queryOptions({
  queryKey: ["instances"],
  queryFn: async () => unwrap(await api.GET("/api/v1/instances")),
  refetchInterval: 5000,
});

/** The cluster's members and leases (empty in single mode), polled every 5 s (D11). */
export const clusterQuery = queryOptions({
  queryKey: ["cluster"],
  queryFn: async () => unwrap(await api.GET("/api/v1/cluster")),
  refetchInterval: 5000,
});

/** One pipeline's full status, polled every 5 s (D20). A missing pipeline (404) is not retried. */
export const pipelineQuery = (id: string) =>
  queryOptions({
    queryKey: ["pipeline", id],
    queryFn: async () =>
      unwrap(
        await api.GET("/api/v1/pipelines/{pipeline}", {
          params: { path: { pipeline: id } },
        })
      ),
    refetchInterval: 5000,
    retry: (count, error) =>
      !(error instanceof ApiProblem && error.status < 500) && count < 2,
  });

/** The internal log as a whole: size, retention, blocked state and orphans, polled every 5 s (D20). */
export const logQuery = queryOptions({
  queryKey: ["log"],
  queryFn: async () => unwrap(await api.GET("/api/v1/log")),
  refetchInterval: 5000,
});
