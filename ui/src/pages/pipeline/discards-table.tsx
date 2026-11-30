import { useInfiniteQuery } from "@tanstack/react-query";
import { useCallback, useMemo } from "react";
import { api, unwrap } from "../../api/client";
import { can } from "../../auth/can";
import { useMe } from "../../auth/me";
import { Button } from "../../components/ui/button";
import { Card } from "../../components/ui/card";
import { formatAgo, formatNumber } from "../../components/ui/format";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";

const PAGE_SIZE = 50;

/**
 * The ranges of entries this pipeline gave up under `discard: old`, most recent last by `seq`,
 * paged by the last `seq`. Hidden without the `ReadDlq` action (the viewer role).
 */
export function DiscardsTable({ pipeline }: { pipeline: string }) {
  const allowed = can(
    useMe().data,
    "GET /api/v1/pipelines/{pipeline}/discards"
  );
  const q = useInfiniteQuery({
    queryKey: ["discards", pipeline],
    queryFn: async ({ pageParam }) =>
      unwrap(
        await api.GET("/api/v1/pipelines/{pipeline}/discards", {
          params: {
            path: { pipeline },
            query: { limit: PAGE_SIZE, after: pageParam },
          },
        })
      ),
    initialPageParam: undefined as number | undefined,
    getNextPageParam: (page) =>
      page.length === PAGE_SIZE ? page.at(-1)?.seq : undefined,
    refetchInterval: 10_000,
    enabled: allowed,
  });
  const rows = useMemo(() => q.data?.pages.flat() ?? [], [q.data]);
  const { fetchNextPage } = q;
  const more = useCallback(() => fetchNextPage(), [fetchNextPage]);
  if (!allowed) {
    return null;
  }
  return (
    <Card title="Discards">
      {q.isError ? (
        <p className="text-failing text-sm" role="alert">
          Could not load the discards.
        </p>
      ) : null}
      {q.isSuccess && rows.length === 0 ? (
        <p className="text-muted text-sm">
          This pipeline has not given up any entries.
        </p>
      ) : null}
      {rows.length > 0 ? (
        <div className="flex flex-col gap-3">
          <Table aria-label="Discards">
            <THead>
              <Tr>
                <Th>Partition</Th>
                <Th>Offsets</Th>
                <Th>Entries</Th>
                <Th>Kind</Th>
                <Th>Reason</Th>
                <Th>When</Th>
              </Tr>
            </THead>
            <TBody>
              {rows.map((d) => (
                <Tr key={d.seq}>
                  <Td label="Partition" numeric>
                    {d.partition}
                  </Td>
                  <Td label="Offsets" numeric>
                    {d.from} to {d.to}
                  </Td>
                  <Td label="Entries" numeric>
                    {formatNumber(d.entries)}
                  </Td>
                  <Td label="Kind">{d.kind}</Td>
                  <Td label="Reason">{d.reason}</Td>
                  <Td label="When">
                    <time dateTime={d.at} title={d.at}>
                      {formatAgo(d.at)}
                    </time>
                  </Td>
                </Tr>
              ))}
            </TBody>
          </Table>
          {q.hasNextPage ? (
            <div>
              <Button onClick={more} pending={q.isFetchingNextPage}>
                Load more
              </Button>
            </div>
          ) : null}
        </div>
      ) : null}
    </Card>
  );
}
