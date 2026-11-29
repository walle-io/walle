import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import { Card } from "../../components/ui/card";
import { EmptyState } from "../../components/ui/empty-state";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";

type ComponentState = components["schemas"]["ComponentState"];

/** The pipeline's workers, one per instance, with their readiness. */
export function WorkersTable({ workers }: { workers: ComponentState[] }) {
  return (
    <Card bodyClassName="p-0 md:p-0" title="Workers">
      {workers.length === 0 ? (
        <EmptyState className="m-4" title="No worker is running">
          A worker appears here once an instance starts it and sends a
          heartbeat.
        </EmptyState>
      ) : (
        <Table aria-label="Workers">
          <THead>
            <Tr>
              <Th>Instance</Th>
              <Th>Host</Th>
              <Th>Ready</Th>
            </Tr>
          </THead>
          <TBody>
            {workers.map((w) => (
              <Tr key={w.instance}>
                <Td label="Instance">
                  <code className="text-muted text-sm">{w.instance}</code>
                </Td>
                <Td label="Host">{w.hostname}</Td>
                <Td label="Ready">
                  <Badge tone={w.ready ? "healthy" : "lagging"}>
                    {w.ready ? "ready" : "not ready"}
                  </Badge>
                </Td>
              </Tr>
            ))}
          </TBody>
        </Table>
      )}
    </Card>
  );
}
