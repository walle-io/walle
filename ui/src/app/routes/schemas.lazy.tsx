import { createLazyRoute } from "@tanstack/react-router";
import { SchemasPage } from "../../pages/schemas/schemas-page";

function SchemasRoute() {
  const { source } = Route.useParams();
  const { table } = Route.useSearch();
  return <SchemasPage source={source} table={table} />;
}

export const Route = createLazyRoute("/app/sources/$source/schemas")({
  component: SchemasRoute,
});
