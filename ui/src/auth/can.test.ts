import { describe, expect, it } from "vitest";
import type { components } from "../api/schema.gen";
import { can, hasDataRead, requiredRole } from "./can";

type Principal = components["schemas"]["Principal"];

const principal = (
  role: Principal["role"],
  permissions: Principal["permissions"] = []
): Principal => ({
  subject: "tester",
  kind: "token",
  role,
  permissions,
  groups: [],
});

describe("can", () => {
  it("lets a viewer read but not pause", () => {
    const viewer = principal("viewer");
    expect(can(viewer, "GET /api/v1/pipelines")).toBe(true);
    expect(can(viewer, "POST /api/v1/pipelines/{pipeline}/pause")).toBe(false);
  });

  it("lets an operator pause", () => {
    expect(
      can(principal("operator"), "POST /api/v1/pipelines/{pipeline}/pause")
    ).toBe(true);
  });

  it("keeps the audit log to admins", () => {
    expect(can(principal("operator"), "GET /api/v1/audit")).toBe(false);
    expect(can(principal("admin"), "GET /api/v1/audit")).toBe(true);
  });

  it("needs data:read for the tail", () => {
    const tail = "GET /api/v1/pipelines/{pipeline}/tail";
    expect(can(principal("viewer"), tail)).toBe(false);
    expect(can(principal("viewer", ["data:read"]), tail)).toBe(true);
  });

  it("lets a viewer open the DLQ list without data:read", () => {
    expect(
      can(principal("viewer"), "GET /api/v1/pipelines/{pipeline}/dlq")
    ).toBe(true);
  });

  it("grants nothing without a role", () => {
    const none = principal(null, ["data:read"]);
    expect(can(none, "GET /api/v1/pipelines")).toBe(false);
    expect(hasDataRead(none)).toBe(true);
  });

  it("grants nothing to an unknown caller", () => {
    expect(can(undefined, "GET /api/v1/me")).toBe(false);
    expect(hasDataRead(undefined)).toBe(false);
  });

  it("reports the required role", () => {
    expect(requiredRole("GET /api/v1/audit")).toBe("admin");
  });
});
