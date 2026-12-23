import { createLazyRoute } from "@tanstack/react-router";
import { ReplaysPage } from "../../pages/replays/list";

function ReplaysRoute() {
  const { pipeline, state } = Route.useSearch();
  return <ReplaysPage pipeline={pipeline} state={state} />;
}

export const Route = createLazyRoute("/app/replays")({
  component: ReplaysRoute,
});
