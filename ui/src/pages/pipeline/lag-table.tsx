import type { components } from "../../api/schema.gen";
import { Card } from "../../components/ui/card";
import { formatNumber } from "../../components/ui/format";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";

type LogLag = components["schemas"]["LogLag"];

/** How far the pipeline is behind the log, per partition. */
export function LagTable({ lag, paused }: { lag: LogLag; paused: boolean }) {
  return (
    <Card
      actions={
        <span className="num text-muted text-sm">
          {formatNumber(lag.changes)} {paused ? "backlog" : "behind"}
        </span>
      }
      bodyClassName="p-0 md:p-0"
      title="Lag"
    >
      {lag.partitions.length === 0 ? (
        <p className="text-muted p-4 text-sm">The log has no partitions yet.</p>
      ) : (
        <Table aria-label="Lag by partition">
          <THead>
            <Tr>
              <Th>Partition</Th>
              <Th className="text-right">Committed</Th>
              <Th className="text-right">End</Th>
              <Th className="text-right">Behind</Th>
            </Tr>
          </THead>
          <TBody>
            {lag.partitions.map((x) => (
              <Tr key={x.partition}>
                <Td label="Partition" numeric>
                  {x.partition}
                </Td>
                <Td label="Committed" numeric>
                  {x.committed}
                </Td>
                <Td label="End" numeric>
                  {x.end}
                </Td>
                <Td label="Behind" numeric>
                  {formatNumber(Math.max(0, x.end - x.committed))}
                </Td>
              </Tr>
            ))}
          </TBody>
        </Table>
      )}
    </Card>
  );
}
