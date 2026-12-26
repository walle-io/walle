import { createLazyRoute } from "@tanstack/react-router";
import { ReplayPage } from "../../pages/replays/detail";

function ReplayRoute() {
  const { replay } = Route.useParams();
  return <ReplayPage id={replay} key={replay} />;
}

export const Route = createLazyRoute("/app/replays/$replay")({
  component: ReplayRoute,
});
