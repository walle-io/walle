import { FileCode2 } from "lucide-react";
import type { components } from "../../api/schema.gen";
import { Badge } from "./badge";

const LABEL: Record<components["schemas"]["ManagedBy"], string> = {
  yaml: "managed by YAML",
};

/** Marks a resource as owned by the config file, so its settings are read-only here (D17). */
export function ManagedByBadge({
  managedBy,
}: {
  managedBy: components["schemas"]["ManagedBy"];
}) {
  return (
    <Badge>
      <FileCode2 aria-hidden="true" className="size-3" />
      {LABEL[managedBy]}
    </Badge>
  );
}
