import { render, screen, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { AssignmentTable } from "./assignment-table";

describe("assignment table", () => {
  it("lists partitions with holder, epoch, halted and unheld state", () => {
    render(
      <AssignmentTable
        assignment={[
          {
            partition: 0,
            instance: "0192-1",
            hostname: "host-1",
            epoch: 9,
            halted: null,
          },
          {
            partition: 1,
            instance: "0192-2",
            hostname: "host-2",
            epoch: 4,
            halted: "sink diverged",
          },
          {
            partition: 2,
            instance: null,
            hostname: null,
            epoch: null,
            halted: null,
          },
        ]}
      />
    );
    const rows = within(
      screen.getByRole("table", { name: "Partition assignment" })
    ).getAllByRole("row");
    // Header + 3 partitions.
    expect(rows).toHaveLength(4);
    expect(
      within(rows[1] as HTMLElement).getByText("host-1")
    ).toBeInTheDocument();
    expect(within(rows[1] as HTMLElement).getByText("9")).toBeInTheDocument();
    expect(
      within(rows[1] as HTMLElement).getByText("running")
    ).toBeInTheDocument();
    expect(
      within(rows[2] as HTMLElement).getByText("halted")
    ).toBeInTheDocument();
    expect(
      within(rows[2] as HTMLElement).getByText("sink diverged")
    ).toBeInTheDocument();
    expect(
      within(rows[3] as HTMLElement).getByText("unheld")
    ).toBeInTheDocument();
  });

  it("renders nothing in single mode", () => {
    const { container } = render(<AssignmentTable assignment={null} />);
    expect(container).toBeEmptyDOMElement();
  });
});
