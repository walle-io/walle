import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Stat, StatGroup } from "./stat";

describe("Stat", () => {
  it("pairs the label with its value and unit", () => {
    render(
      <StatGroup>
        <Stat label="Lag" unit="changes" value={1204} />
      </StatGroup>
    );
    expect(screen.getByRole("term")).toHaveTextContent("Lag");
    expect(screen.getAllByRole("definition")[0]).toHaveTextContent(
      "1204changes"
    );
  });

  it("shows a dash and no unit when the value is not known yet", () => {
    render(
      <StatGroup>
        <Stat label="Rate" unit="/s" value={null} />
      </StatGroup>
    );
    expect(screen.getAllByRole("definition")[0]).toHaveTextContent("—");
    expect(screen.queryByText("/s")).toBeNull();
  });
});
