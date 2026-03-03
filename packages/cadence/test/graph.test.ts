import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { defineWorkflow, GraphError, sinks, validateGraph } from "../src/index.js";

/** A random DAG: step i may only depend on steps with a smaller index. */
const dag = fc.integer({ min: 1, max: 25 }).chain((n) =>
  fc.tuple(...Array.from({ length: n }, (_, i) => fc.subarray(Array.from({ length: i }, (_, j) => j)))).map((deps) =>
    Object.fromEntries(deps.map((ds, i) => [`s${i}`, ds.map((j) => `s${j}`)])),
  ),
);

describe("INV-17 workflow graphs", () => {
  it("accepts any DAG and returns an order where every step comes after its dependencies (property)", () => {
    fc.assert(
      fc.property(dag, (g) => {
        const order = validateGraph(g);
        expect(order.length).toBe(Object.keys(g).length);
        const pos = new Map(order.map((s, i) => [s, i]));
        for (const [s, deps] of Object.entries(g)) for (const d of deps) expect(pos.get(d)!).toBeLessThan(pos.get(s)!);
      }),
      { numRuns: 300 },
    );
  });

  it("rejects any graph with a cycle (property: add a back edge to a DAG path)", () => {
    fc.assert(
      fc.property(fc.integer({ min: 2, max: 20 }), fc.nat(), fc.nat(), (n, a, b) => {
        // chain s0 <- s1 <- ... <- s(n-1), then make an earlier step depend on a later one
        const g: Record<string, string[]> = Object.fromEntries(Array.from({ length: n }, (_, i) => [`s${i}`, i ? [`s${i - 1}`] : []]));
        const lo = a % (n - 1);
        const hi = lo + 1 + (b % (n - 1 - lo));
        g[`s${lo}`]!.push(`s${hi}`);
        expect(() => validateGraph(g)).toThrow(/cycle/);
      }),
    );
  });

  it("rejects self, unknown and duplicate dependencies, empty graphs and bad names", () => {
    expect(() => validateGraph({ a: ["a"] })).toThrow(/itself/);
    expect(() => validateGraph({ a: ["zz"] })).toThrow(/unknown/);
    expect(() => validateGraph({ a: [], b: ["a", "a"] })).toThrow(/twice/);
    expect(() => validateGraph({})).toThrow(GraphError);
    expect(() => validateGraph({ "Bad Name": [] })).toThrow(/name/);
    expect(() => defineWorkflow({ name: "w", steps: { a: { deps: ["b"], run: async () => 1 }, b: { deps: ["a"], run: async () => 1 } } })).toThrow(/cycle/);
  });

  it("sinks are the steps nothing depends on", () => {
    expect(sinks({ a: [], b: ["a"], c: ["a"], d: ["b"] })).toEqual(["c", "d"]);
  });
});
