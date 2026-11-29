import { createLazyRoute } from "@tanstack/react-router";
import { PipelinePage } from "../../pages/pipeline/pipeline-page";

function PipelineRoute() {
  const { pipeline } = Route.useParams();
  const { tab, status, partition } = Route.useSearch();
  return (
    <PipelinePage
      id={pipeline}
      partition={partition}
      status={status}
      tab={tab}
    />
  );
}

export const Route = createLazyRoute("/app/pipelines/$pipeline")({
  component: PipelineRoute,
});
