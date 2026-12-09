// Where each API operation lives on the Scalar reference page: its anchor, "#tag/<tag>/<METHOD><path>",
// read from the committed openapi.json. Used by the redirects from the old per-operation URLs.
import openapi from "../../../openapi.json";

interface Operation {
  operationId?: string;
  tags?: string[];
}

const METHODS = ["get", "post", "put", "patch", "delete"] as const;

export const operationAnchors: Map<string, string> = new Map(
  Object.entries(
    openapi.paths as Record<string, Record<string, Operation>>
  ).flatMap(([path, item]) =>
    METHODS.flatMap((method) => {
      const op = item[method];
      if (!op?.operationId) {
        return [];
      }
      const tag = op.tags?.[0] ?? "default";
      return [
        [op.operationId, `tag/${tag}/${method.toUpperCase()}${path}`] as const,
      ];
    })
  )
);
