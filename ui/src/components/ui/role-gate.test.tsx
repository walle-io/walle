import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { components } from "../../api/schema.gen";
import { operator, viewer } from "../../test/fixtures";
import { testQueryClient } from "../../test/render-app";
import { Button } from "./button";
import { RoleGate } from "./role-gate";

type Principal = components["schemas"]["Principal"];

function renderGate(
  me: Principal,
  mode: "hide" | "disable",
  onClick = vi.fn()
) {
  const client = testQueryClient();
  client.setQueryData(["me"], me);
  render(
    <QueryClientProvider client={client}>
      <RoleGate mode={mode} op="POST /api/v1/pipelines/{pipeline}/pause">
        <Button onClick={onClick}>Pause</Button>
      </RoleGate>
    </QueryClientProvider>
  );
  return onClick;
}

describe("RoleGate", () => {
  it("disables with the role tooltip", async () => {
    const user = userEvent.setup();
    const onClick = renderGate(viewer, "disable");
    const button = screen.getByRole("button", { name: "Pause" });
    expect(button).toHaveAttribute("aria-disabled", "true");
    await user.click(button);
    expect(onClick).not.toHaveBeenCalled();
    await user.keyboard("{Enter}");
    expect(onClick).not.toHaveBeenCalled();
    await user.hover(button);
    expect(
      (await screen.findAllByText("Needs the operator role"))[0]
    ).toBeInTheDocument();
  });

  it("names data:read when the role is enough but the permission is missing", async () => {
    const user = userEvent.setup();
    const client = testQueryClient();
    client.setQueryData(["me"], viewer);
    render(
      <QueryClientProvider client={client}>
        <RoleGate mode="disable" op="GET /api/v1/pipelines/{pipeline}/tail">
          <Button>Open tail</Button>
        </RoleGate>
      </QueryClientProvider>
    );
    await user.hover(screen.getByRole("button", { name: "Open tail" }));
    expect(
      (await screen.findAllByText("Needs data:read"))[0]
    ).toBeInTheDocument();
  });

  it("hides in hide mode", () => {
    renderGate(viewer, "hide");
    expect(screen.queryByRole("button", { name: "Pause" })).toBeNull();
  });

  it("passes through when allowed", async () => {
    const user = userEvent.setup();
    const onClick = renderGate(operator, "disable");
    const button = screen.getByRole("button", { name: "Pause" });
    expect(button).not.toHaveAttribute("aria-disabled");
    await user.click(button);
    expect(onClick).toHaveBeenCalledOnce();
  });
});
