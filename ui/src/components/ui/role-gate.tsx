import { Slot } from "radix-ui";
import type { MouseEvent, ReactElement } from "react";
import type { OperationKey } from "../../api/permissions.gen";
import { can, requiredRole } from "../../auth/can";
import type { Principal } from "../../auth/me";
import { useMe } from "../../auth/me";
import { Tooltip } from "./tooltip";

/** Why `me` cannot call `op`, as a tooltip line: the missing role, else the missing permission. */
export function missingPermission(
  me: Principal | undefined,
  op: OperationKey
): string {
  const roleIsEnough =
    me !== undefined && can({ ...me, permissions: ["data:read"] }, op);
  return roleIsEnough
    ? "Needs data:read"
    : `Needs the ${requiredRole(op)} role`;
}

function block(event: MouseEvent) {
  event.preventDefault();
  event.stopPropagation();
}

/**
 * Shows `children` only when the caller may call `op` (D17). In `hide` mode it renders nothing
 * otherwise; in `disable` mode the child stays visible and focusable, marked `aria-disabled`,
 * with a tooltip naming what is missing, so viewers can see that the action exists.
 */
export function RoleGate({
  op,
  mode,
  children,
}: {
  op: OperationKey;
  mode: "hide" | "disable";
  children: ReactElement;
}) {
  const me = useMe().data;
  if (can(me, op)) {
    return children;
  }
  if (mode === "hide") {
    return null;
  }
  return (
    <Tooltip content={missingPermission(me, op)}>
      <Slot.Root aria-disabled="true" onClickCapture={block}>
        {children}
      </Slot.Root>
    </Tooltip>
  );
}
