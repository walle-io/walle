import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { ConfirmDialog } from "./confirm-dialog";

const noop = () => undefined;
const CANNOT_UNDO = /cannot be undone/u;
const TYPE_TO_CONFIRM = /type orders to confirm/iu;

describe("ConfirmDialog", () => {
  it("can name what its other button does", async () => {
    const user = userEvent.setup();
    const onOpenChange = vi.fn();
    render(
      <ConfirmDialog
        confirmLabel="Cancel replay"
        dismissLabel="Keep running"
        onConfirm={noop}
        onOpenChange={onOpenChange}
        open
        title="Cancel rp-1?"
      />
    );
    expect(screen.queryByRole("button", { name: "Cancel" })).toBeNull();
    await user.click(screen.getByRole("button", { name: "Keep running" }));
    expect(onOpenChange).toHaveBeenCalledWith(false);
  });

  it("typed confirmation enables the confirm button only on exact text", async () => {
    const user = userEvent.setup();
    const onConfirm = vi.fn();
    render(
      <ConfirmDialog
        confirmLabel="Discard all"
        confirmText="orders"
        description="Every parked change of orders is dropped. This cannot be undone."
        onConfirm={onConfirm}
        onOpenChange={noop}
        open
        title="Discard every entry?"
        tone="danger"
      />
    );
    const dialog = screen.getByRole("dialog", { name: "Discard every entry?" });
    expect(dialog).toHaveAccessibleDescription(CANNOT_UNDO);
    const confirm = screen.getByRole("button", { name: "Discard all" });
    const input = screen.getByRole("textbox", {
      name: TYPE_TO_CONFIRM,
    });
    expect(confirm).toBeDisabled();

    await user.type(input, "order");
    expect(confirm).toBeDisabled();
    await user.type(input, "s ");
    expect(confirm).toBeDisabled();
    await user.clear(input);
    await user.type(input, "Orders");
    expect(confirm).toBeDisabled();
    await user.clear(input);
    await user.type(input, "orders");
    expect(confirm).toBeEnabled();

    await user.click(confirm);
    expect(onConfirm).toHaveBeenCalledOnce();
  });

  it("cancel closes without confirming", async () => {
    const user = userEvent.setup();
    const onConfirm = vi.fn();
    const onOpenChange = vi.fn();
    render(
      <ConfirmDialog
        confirmLabel="Pause"
        onConfirm={onConfirm}
        onOpenChange={onOpenChange}
        open
        title="Pause orders?"
      />
    );
    expect(screen.getByRole("button", { name: "Pause" })).toBeEnabled();
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(onOpenChange).toHaveBeenCalledWith(false);
    expect(onConfirm).not.toHaveBeenCalled();
  });
});
