import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useCallback } from "react";
import { describe, expect, it } from "vitest";
import { Button } from "./button";
import { ToastProvider, useToast } from "./toast";

function Trigger() {
  const toast = useToast();
  const show = useCallback(
    () =>
      toast({
        title: "Paused orders",
        description: "Workers stop within 2 s.",
      }),
    [toast]
  );
  return <Button onClick={show}>Pause</Button>;
}

describe("toast", () => {
  it("shows a toast and dismisses it", async () => {
    const user = userEvent.setup();
    render(
      <ToastProvider>
        <Trigger />
      </ToastProvider>
    );
    await user.click(screen.getByRole("button", { name: "Pause" }));
    expect(await screen.findByText("Paused orders")).toBeInTheDocument();
    expect(screen.getByText("Workers stop within 2 s.")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Dismiss" }));
    expect(screen.queryByText("Paused orders")).toBeNull();
  });

  it("needs a provider", () => {
    expect(() => render(<Trigger />)).toThrow("useToast needs a ToastProvider");
  });
});
