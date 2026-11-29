import { createLazyRoute } from "@tanstack/react-router";
import { BackfillsPage } from "../../pages/backfills/backfills-page";

function BackfillsRoute() {
  const { source, state } = Route.useSearch();
  return <BackfillsPage source={source} state={state} />;
}

export const Route = createLazyRoute("/app/backfills")({
  component: BackfillsRoute,
});
