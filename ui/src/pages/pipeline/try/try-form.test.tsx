import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { TryForm } from "./try-form";
import { INITIAL_FIELDS, toParams } from "./try-params";

const RUNNING = /running/iu;

describe("try form", () => {
  it("runs on submit and disables Run while running", async () => {
    const onRun = vi.fn();
    const { rerender } = render(
      <TryForm
        fields={INITIAL_FIELDS}
        onChange={vi.fn()}
        onRun={onRun}
        running={false}
      />
    );
    await userEvent.click(screen.getByRole("button", { name: "Run" }));
    expect(onRun).toHaveBeenCalledTimes(1);
    rerender(
      <TryForm
        fields={INITIAL_FIELDS}
        onChange={vi.fn()}
        onRun={onRun}
        running
      />
    );
    expect(
      (screen.getByRole("button", { name: RUNNING }) as HTMLButtonElement)
        .disabled
    ).toBe(true);
  });

  it("clamps typed values into the API's ranges", () => {
    expect(toParams({ limit: "0", table: " ", op: "", wait: "99" })).toEqual({
      limit: 1,
      table: undefined,
      op: undefined,
      wait_ms: 20_000,
    });
    expect(
      toParams({ limit: "x", table: "a.b", op: "delete", wait: "" })
    ).toEqual({ limit: 20, table: "a.b", op: "delete", wait_ms: 10_000 });
  });
});
