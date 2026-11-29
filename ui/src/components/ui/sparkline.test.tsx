import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { Sparkline, sparklinePoints } from "./sparkline";

describe("Sparkline", () => {
  it("labels the image with the series and its last value", () => {
    render(<Sparkline label="Delivered per second" values={[3, 8, 12.25]} />);
    const img = screen.getByRole("img", { name: "Delivered per second: 12.3" });
    expect(img.querySelector("polyline")).not.toBeNull();
  });

  it("says there is no data yet and draws no line", () => {
    render(<Sparkline label="Read per second" values={[]} />);
    const img = screen.getByRole("img", {
      name: "Read per second: no data yet",
    });
    expect(img.querySelector("polyline")).toBeNull();
  });

  it("scales points into the box and keeps a flat series mid-height", () => {
    expect(sparklinePoints([0, 10])).toBe("0.00,22.00 100.00,2.00");
    expect(sparklinePoints([5, 5, 5])).toBe(
      "0.00,12.00 50.00,12.00 100.00,12.00"
    );
  });
});
