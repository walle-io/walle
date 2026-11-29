import { useQuery } from "@tanstack/react-query";
import { api, unwrap } from "../../../api/client";
import { Card } from "../../../components/ui/card";
import { formatAgo } from "../../../components/ui/format";
import { Table, TBody, Td, THead, Th, Tr } from "../../../components/ui/table";

/** What left the pipeline undelivered, most recent first, polled every 10 s (D20). */
export function TombstonesPanel({
  pipeline,
  dataRead,
}: {
  pipeline: string;
  dataRead: boolean;
}) {
  const q = useQuery({
    queryKey: ["dlq", pipeline, "tombstones"],
    queryFn: async () =>
      unwrap(
        await api.GET("/api/v1/pipelines/{pipeline}/dlq/tombstones", {
          params: { path: { pipeline }, query: { limit: 50 } },
        })
      ),
    refetchInterval: 10_000,
  });
  const rows = q.data ?? [];
  return (
    <Card title="Left undelivered">
      {q.isError ? (
        <p className="text-failing p-3 text-sm" role="alert">
          Could not load the tombstones.
        </p>
      ) : null}
      {q.isSuccess && rows.length === 0 ? (
        <p className="text-muted p-3 text-sm">
          No change has left this pipeline undelivered. Skipped, discarded and
          expired changes appear here, without their payload.
        </p>
      ) : null}
      {rows.length > 0 ? (
        <Table aria-label="Tombstones">
          <THead>
            <Tr>
              <Th>Reason</Th>
              <Th>Partition</Th>
              <Th>Offset</Th>
              <Th>Key</Th>
              <Th>When</Th>
            </Tr>
          </THead>
          <TBody>
            {rows.map((t) => (
              <Tr key={`${t.partition}:${t.offset}:${t.at}`}>
                <Td label="Reason">{t.reason}</Td>
                <Td label="Partition" numeric>
                  {t.partition}
                </Td>
                <Td label="Offset" numeric>
                  {t.offset}
                </Td>
                <Td label="Key">
                  {dataRead ? (
                    <code>{t.key}</code>
                  ) : (
                    <span className="text-faint">needs data:read</span>
                  )}
                </Td>
                <Td label="When">
                  <time dateTime={t.at} title={t.at}>
                    {formatAgo(t.at)}
                  </time>
                </Td>
              </Tr>
            ))}
          </TBody>
        </Table>
      ) : null}
    </Card>
  );
}
