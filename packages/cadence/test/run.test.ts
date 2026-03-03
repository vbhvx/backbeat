import { getJob, type Pool, type Worker } from "@backbeat/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createCadence, defineWorkflow, getRun, listRuns, type Cadence } from "../src/index.js";
import { cadenceWorker, fast, freshPool, sleep, until } from "./helpers.js";

let pool: Pool;
let cad: Cadence;
const workers: Worker[] = [];
let failC = 0; // how many times step c should fail before succeeding

beforeAll(async () => {
  pool = await freshPool(40);
  const trace = (ev: string) => async (ctx: { runId: string; step: string }) => {
    await pool.query("INSERT INTO trace (run_id, step, ev) VALUES ($1, $2, $3)", [ctx.runId, ctx.step, ev]);
  };
  const step = (name: string, deps: string[], extra: (ctx: any) => Promise<void> = async () => undefined) => ({
    deps,
    maxAttempts: 3,
    backoff: fast,
    run: async (ctx: any) => {
      await trace("start")(ctx);
      await sleep(Math.random() * 15);
      await extra(ctx);
      await trace("end")(ctx);
      return { step: name, sum: (ctx.input as { n: number }).n + Object.values(ctx.deps as Record<string, { sum: number }>).reduce((a, d) => a + d.sum, 0) };
    },
  });
  const diamond = defineWorkflow({
    name: "diamond",
    steps: {
      a: step("a", []),
      b: step("b", ["a"]),
      c: step("c", ["a"], async (ctx) => {
        if (ctx.attempt <= failC) throw new Error(`c fails on attempt ${ctx.attempt}`);
      }),
      d: step("d", ["b", "c"]),
    },
  });
  cad = createCadence(pool, [diamond]);
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  for (const w of workers.splice(0)) await w.stop(2000);
  await pool.query("TRUNCATE cadence_steps, cadence_runs, trace, bb_jobs, bb_attempts CASCADE");
  failC = 0;
});

const runState = (id: string) => async () => (await getRun(pool, id))!.state;

describe("Cadence runs", () => {
  it("INV-18: steps start only after their dependencies finished, and receive their outputs", async () => {
    workers.push(cadenceWorker(pool, cad));
    const run = await cad.start("diamond", { n: 1 });
    await until(async () => (await runState(run.id)()) === "succeeded");
    const t = await pool.query("SELECT step, ev, at FROM trace WHERE run_id = $1", [run.id]);
    const at = (s: string, ev: string) => t.rows.find((r) => r.step === s && r.ev === ev)!.at.getTime();
    expect(at("b", "start")).toBeGreaterThanOrEqual(at("a", "end"));
    expect(at("c", "start")).toBeGreaterThanOrEqual(at("a", "end"));
    expect(at("d", "start")).toBeGreaterThanOrEqual(Math.max(at("b", "end"), at("c", "end")));
    const got = await getRun(pool, run.id);
    // a = 1, b = 1 + 1, c = 1 + 1, d = 1 + 2 + 2
    expect(got!.output).toEqual({ d: { step: "d", sum: 5 } });
    expect(got!.steps.map((s) => [s.step, s.state, s.executions])).toEqual([
      ["a", "succeeded", 1],
      ["b", "succeeded", 1],
      ["c", "succeeded", 1],
      ["d", "succeeded", 1],
    ]);
  });

  it("INV-19: 60 diamond runs on 3 workers: parallel steps finishing together never strand their dependent", async () => {
    for (let i = 0; i < 3; i++) workers.push(cadenceWorker(pool, cad));
    const runs = await Promise.all(Array.from({ length: 60 }, (_, i) => cad.start("diamond", { n: i })));
    await until(async () => (await pool.query("SELECT count(*)::int n FROM cadence_runs WHERE state = 'succeeded'")).rows[0].n === 60, 60_000);
    const outs = await pool.query("SELECT input, output FROM cadence_runs");
    for (const r of outs.rows) expect(r.output.d.sum).toBe(5 * r.input.n);
    const dupes = await pool.query("SELECT count(*)::int n FROM cadence_steps WHERE executions <> 1");
    expect(dupes.rows[0].n).toBe(0);
    // No repair was needed: the run lock made fan-in correct without the reconciler.
    expect((await cad.reconcile()).repaired).toBe(0);
    expect(runs.length).toBe(60);
  });

  it("a step that fails is retried with its own policy; the run still succeeds", async () => {
    failC = 2;
    workers.push(cadenceWorker(pool, cad));
    const run = await cad.start("diamond", { n: 1 });
    await until(async () => (await runState(run.id)()) === "succeeded");
    const c = (await getRun(pool, run.id))!.steps.find((s) => s.step === "c")!;
    expect(c.attempts).toBe(3);
    expect(c.executions).toBe(3);
  });

  it("INV-21: a step out of attempts fails the run; dependents never run; retryRun finishes it", async () => {
    failC = 99;
    workers.push(cadenceWorker(pool, cad));
    const run = await cad.start("diamond", { n: 1 });
    await until(async () => (await runState(run.id)()) === "failed");
    const failed = await getRun(pool, run.id);
    expect(failed!.error).toMatch(/step c failed: Error: c fails on attempt 3/);
    expect(failed!.steps.find((s) => s.step === "d")!.state).toBe("pending");
    expect(failed!.steps.find((s) => s.step === "b")!.state).toBe("succeeded");
    failC = 0;
    await cad.retryRun(run.id);
    await until(async () => (await runState(run.id)()) === "succeeded");
    const done = await getRun(pool, run.id);
    expect(done!.steps.map((s) => s.executions)).toEqual([1, 1, 4, 1]); // only c re-ran
    await expect(cad.retryRun(run.id)).rejects.toThrow(/only failed runs/);
  });

  it("an operator requeue of the dead step job (from the dead-letter view) revives the run too", async () => {
    failC = 99;
    workers.push(cadenceWorker(pool, cad));
    const run = await cad.start("diamond", { n: 2 });
    await until(async () => (await runState(run.id)()) === "failed");
    failC = 0;
    const jobId = (await getRun(pool, run.id))!.steps.find((s) => s.step === "c")!.jobId!;
    const { requeue } = await import("@backbeat/core");
    await requeue(pool, jobId);
    await until(async () => (await runState(run.id)()) === "succeeded");
    expect((await getJob(pool, jobId))!.state).toBe("succeeded");
  });

  it("idempotent start, cancel, listing", async () => {
    const a = await cad.start("diamond", { n: 1 }, { idempotencyKey: "order-9" });
    const b = await cad.start("diamond", { n: 1 }, { idempotencyKey: "order-9" });
    expect(b.created).toBe(false);
    expect(b.id).toBe(a.id);
    const c = await cad.cancelRun(a.id);
    expect(c.state).toBe("cancelled");
    expect((await listRuns(pool, { state: "cancelled" })).map((r) => r.id)).toEqual([a.id]);
    await expect(cad.start("nope")).rejects.toThrow(/not found/);
  });

  it("starting inside a rolled-back transaction leaves nothing", async () => {
    const { withTx } = await import("@backbeat/core");
    await expect(
      withTx(pool, async (tx) => {
        await cad.start("diamond", { n: 1 }, { tx });
        throw new Error("abort");
      }),
    ).rejects.toThrow("abort");
    expect((await pool.query("SELECT (SELECT count(*) FROM cadence_runs)::int r, (SELECT count(*) FROM bb_jobs)::int j")).rows[0]).toEqual({ r: 0, j: 0 });
  });
});
