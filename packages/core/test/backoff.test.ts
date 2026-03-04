import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { backoffCeiling, backoffDelay, type BackoffPolicy } from "../src/index.js";

const policy = fc.record<BackoffPolicy>({
  kind: fc.constantFrom("exponential", "fixed"),
  baseMs: fc.integer({ min: 0, max: 60_000 }),
  capMs: fc.integer({ min: 0, max: 3_600_000 }),
  jitter: fc.constantFrom("none", "full", "equal"),
});

describe("INV-4 retry schedule (pure)", () => {
  it("exponential without jitter doubles from base and stops at the cap", () => {
    const p: BackoffPolicy = { kind: "exponential", baseMs: 1000, capMs: 60_000, jitter: "none" };
    expect([1, 2, 3, 4, 5, 6, 7, 8].map((n) => backoffDelay(p, n))).toEqual([1000, 2000, 4000, 8000, 16000, 32000, 60000, 60000]);
  });

  it("fixed is constant", () => {
    const p: BackoffPolicy = { kind: "fixed", baseMs: 250, capMs: 60_000, jitter: "none" };
    expect([1, 5, 50].map((n) => backoffDelay(p, n))).toEqual([250, 250, 250]);
  });

  it("is never negative, never above the cap, and inside the jitter band (property)", () => {
    fc.assert(
      fc.property(policy, fc.integer({ min: 1, max: 2000 }), fc.double({ min: 0, max: 1, maxExcluded: true, noNaN: true }), (p, n, r) => {
        const d = backoffDelay(p, n, () => r);
        const ceil = backoffCeiling(p, n);
        expect(Number.isInteger(d)).toBe(true);
        expect(d).toBeGreaterThanOrEqual(0);
        expect(d).toBeLessThanOrEqual(Math.max(0, p.capMs));
        expect(d).toBeLessThanOrEqual(ceil);
        if (p.jitter === "none") expect(d).toBe(Math.floor(ceil));
        if (p.jitter === "equal") expect(d).toBeGreaterThanOrEqual(Math.floor(ceil / 2));
      }),
      { numRuns: 2000 },
    );
  });

  it("the ceiling is monotone non-decreasing in the attempt number (property)", () => {
    fc.assert(
      fc.property(policy, fc.integer({ min: 1, max: 1500 }), (p, n) => {
        expect(backoffCeiling(p, n + 1)).toBeGreaterThanOrEqual(backoffCeiling(p, n));
      }),
    );
  });

  it("rejects attempt numbers below 1", () => {
    expect(() => backoffDelay({ kind: "fixed", baseMs: 1, capMs: 1, jitter: "none" }, 0)).toThrow(RangeError);
  });
});
