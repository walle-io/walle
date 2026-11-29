import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { pipelineStatus, StatusBadge } from "./badge";
import { ManagedByBadge } from "./managed-by-badge";

describe("badges", () => {
  it("maps pipeline states to statuses", () => {
    expect(pipelineStatus("running")).toBe("healthy");
    expect(pipelineStatus("degraded")).toBe("lagging");
    expect(pipelineStatus("paused")).toBe("paused");
    expect(pipelineStatus("stopped")).toBe("failing");
  });

  it("says the status in words, not colour alone", () => {
    render(<StatusBadge label="stopped" status="failing" />);
    expect(screen.getByText("stopped")).toBeInTheDocument();
  });

  it("marks YAML-managed resources", () => {
    render(<ManagedByBadge managedBy="yaml" />);
    expect(screen.getByText("managed by YAML")).toBeInTheDocument();
  });
});
