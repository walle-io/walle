import type { components } from "../../api/schema.gen";
import { Badge } from "../../components/ui/badge";
import { Card } from "../../components/ui/card";
import { Table, TBody, Td, THead, Th, Tr } from "../../components/ui/table";

type PartitionAssignment = components["schemas"]["PartitionAssignment"];

function Holding({ a }: { a: PartitionAssignment }) {
  if (a.instance === null) {
    return <Badge tone="failing">unheld</Badge>;
  }
  if (a.halted) {
    return (
      <span className="flex flex-wrap items-center gap-1">
        <Badge tone="failing">halted</Badge>
        <span className="text-failing text-sm">{a.halted}</span>
      </span>
    );
  }
  return <Badge tone="healthy">running</Badge>;
}

/** Which instance holds each partition, with its lease epoch (D11). Nothing in single mode. */
export function AssignmentTable({
  assignment,
}: {
  assignment: PartitionAssignment[] | null;
}) {
  if (assignment === null) {
    return null;
  }
  return (
    <Card bodyClassName="p-0 md:p-0" title="Partition assignment">
      <Table aria-label="Partition assignment">
        <THead>
          <Tr>
            <Th>Partition</Th>
            <Th>Instance</Th>
            <Th>Epoch</Th>
            <Th>State</Th>
          </Tr>
        </THead>
        <TBody>
          {assignment.map((a) => (
            <Tr
              className={a.instance === null ? "bg-failing-soft" : undefined}
              key={a.partition}
            >
              <Td label="Partition">{a.partition}</Td>
              <Td label="Instance">{a.hostname ?? a.instance ?? "—"}</Td>
              <Td label="Epoch">{a.epoch ?? "—"}</Td>
              <Td label="State">
                <Holding a={a} />
              </Td>
            </Tr>
          ))}
        </TBody>
      </Table>
    </Card>
  );
}
