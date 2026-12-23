import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { resolveLocal, zoneLabel } from "./time";

const zone = process.env.TZ;

function inZone(tz: string) {
  process.env.TZ = tz;
}

beforeEach(() => inZone("Europe/Berlin"));
afterEach(() => {
  process.env.TZ = zone;
});

const rfc3339 = (text: string) => resolveLocal(text).map((c) => c.rfc3339);

describe("local times", () => {
  it("are sent with the zone's offset on that day", () => {
    expect(rfc3339("2026-01-02T00:00")).toEqual(["2026-01-02T00:00:00+01:00"]);
    expect(rfc3339("2026-07-02T00:00:07")).toEqual([
      "2026-07-02T00:00:07+02:00",
    ]);
    expect(resolveLocal("2026-01-02T00:00")[0]?.utc).toBe(
      "2026-01-01T23:00:00Z"
    );
  });

  it("keep a negative and a half-hour offset", () => {
    inZone("America/New_York");
    expect(rfc3339("2026-01-02T03:04")).toEqual(["2026-01-02T03:04:00-05:00"]);
    inZone("Asia/Kolkata");
    expect(rfc3339("2026-01-02T03:04")).toEqual(["2026-01-02T03:04:00+05:30"]);
    inZone("UTC");
    expect(rfc3339("2026-01-02T03:04")).toEqual(["2026-01-02T03:04:00+00:00"]);
  });

  it("do not exist in the hour the clocks skip", () => {
    expect(rfc3339("2026-03-29T02:30")).toEqual([]);
    expect(rfc3339("2026-03-29T01:59")).toEqual(["2026-03-29T01:59:00+01:00"]);
    expect(rfc3339("2026-03-29T03:00")).toEqual(["2026-03-29T03:00:00+02:00"]);
  });

  it("happen twice in the hour the clocks repeat, earlier first", () => {
    expect(resolveLocal("2026-10-25T02:30")).toEqual([
      {
        rfc3339: "2026-10-25T02:30:00+02:00",
        utc: "2026-10-25T00:30:00Z",
        offset: "+02:00",
      },
      {
        rfc3339: "2026-10-25T02:30:00+01:00",
        utc: "2026-10-25T01:30:00Z",
        offset: "+01:00",
      },
    ]);
  });

  it("are nothing when the text is not a time", () => {
    expect(resolveLocal("")).toEqual([]);
    expect(resolveLocal("2026-02-30T00:00")).toEqual([]);
  });

  it("name the browser's zone", () => {
    expect(zoneLabel()).toContain("Europe/Berlin");
  });
});
