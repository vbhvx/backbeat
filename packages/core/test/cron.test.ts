import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { nextCron, parseCron } from "../src/index.js";

const at = (s: string) => new Date(s);

describe("cron", () => {
  it("every minute", () => {
    expect(nextCron("* * * * *", at("2026-01-01T10:00:30Z")).toISOString()).toBe("2026-01-01T10:01:00.000Z");
  });
  it("steps, ranges and lists", () => {
    expect(nextCron("*/15 * * * *", at("2026-01-01T10:16:00Z")).toISOString()).toBe("2026-01-01T10:30:00.000Z");
    expect(nextCron("0 9-17/4 * * *", at("2026-01-01T10:00:00Z")).toISOString()).toBe("2026-01-01T13:00:00.000Z");
    expect(nextCron("5,35 * * * *", at("2026-01-01T10:06:00Z")).toISOString()).toBe("2026-01-01T10:35:00.000Z");
  });
  it("month and year rollover", () => {
    expect(nextCron("0 0 1 1 *", at("2026-03-01T00:00:00Z")).toISOString()).toBe("2027-01-01T00:00:00.000Z");
    expect(nextCron("0 12 29 2 *", at("2026-03-01T00:00:00Z")).toISOString()).toBe("2028-02-29T12:00:00.000Z");
  });
  it("day-of-week, with 7 meaning Sunday, and OR when both day fields are set", () => {
    expect(nextCron("0 8 * * 1", at("2026-12-09T00:00:00Z")).toISOString()).toBe("2026-12-14T08:00:00.000Z"); // Monday
    expect(nextCron("0 0 * * 7", at("2026-12-09T00:00:00Z")).toISOString()).toBe("2026-12-13T00:00:00.000Z"); // Sunday
    expect(nextCron("0 0 1 * 1", at("2026-12-09T00:00:00Z")).toISOString()).toBe("2026-12-14T00:00:00.000Z"); // Monday before the 1st
  });
  it("rejects malformed expressions", () => {
    for (const bad of ["", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "*/0 * * * *", "a * * * *", "5-1 * * * *"]) expect(() => parseCron(bad)).toThrow();
  });
  it("next fire is strictly after, minute-aligned and matches the fields (property)", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 0, max: 59 }),
        fc.integer({ min: 0, max: 23 }),
        fc.date({ min: at("2020-01-01T00:00:00Z"), max: at("2035-01-01T00:00:00Z"), noInvalidDate: true }),
        (m, h, after) => {
          const n = nextCron(`${m} ${h} * * *`, after);
          expect(n.getTime()).toBeGreaterThan(after.getTime());
          expect(n.getTime() - after.getTime()).toBeLessThanOrEqual(86_400_000);
          expect(n.getUTCMinutes()).toBe(m);
          expect(n.getUTCHours()).toBe(h);
          expect(n.getUTCSeconds()).toBe(0);
        },
      ),
    );
  });
});
