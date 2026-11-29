import type { OperationKey } from "../api/permissions.gen";
import { OPERATIONS } from "../api/permissions.gen";
import type { components } from "../api/schema.gen";

type Principal = components["schemas"]["Principal"];
type Role = components["schemas"]["Role"];

const RANK: Record<Role, number> = { viewer: 0, operator: 1, admin: 2 };

/** Whether the caller holds `data:read` on top of their role. */
export function hasDataRead(me: Principal | undefined): boolean {
  return me?.permissions.includes("data:read") ?? false;
}

/** The lowest role the operation needs. */
export function requiredRole(op: OperationKey): Role {
  return OPERATIONS[op].role;
}

/**
 * Whether the server would let `me` call `op`: the role is high enough, and `data:read` is held
 * where the operation needs it. An operation whose data is optional (the DLQ list) needs only
 * the role; the answer omits the data without `data:read`.
 */
export function can(me: Principal | undefined, op: OperationKey): boolean {
  if (!me?.role) {
    return false;
  }
  const { role, dataRead } = OPERATIONS[op];
  if (RANK[me.role] < RANK[role]) {
    return false;
  }
  return dataRead !== "required" || hasDataRead(me);
}
