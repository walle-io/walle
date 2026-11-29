import type { UseQueryResult } from "@tanstack/react-query";
import { useQuery } from "@tanstack/react-query";
import { api, unwrap } from "../api/client";
import type { OperationKey } from "../api/permissions.gen";
import type { components } from "../api/schema.gen";
import { can } from "./can";

export type Principal = components["schemas"]["Principal"];

export const ME_KEY = ["me"] as const;

export const meQuery = {
  queryKey: ME_KEY,
  queryFn: async () => unwrap(await api.GET("/api/v1/me")),
  staleTime: 60_000,
};

/** Who the caller is (`GET /api/v1/me`), cached for 60 s. */
export function useMe(): UseQueryResult<Principal> {
  return useQuery(meQuery);
}

/** Whether the caller may call `op`; `false` until `/me` has answered. */
export function useCan(op: OperationKey): boolean {
  return can(useMe().data, op);
}
