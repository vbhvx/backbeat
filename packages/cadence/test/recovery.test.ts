import { claim, complete, LeaseLost, listAttempts, type Pool } from "@backbeat/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createCadence, defineWorkflow, getRun, STEP_QUEUE, type Cadence } from "../src/index.js";
import { cadenceWorker, freshPool, sleep, until } from "./helpers.js";

let pool: Pool;
let cad: Cadence;
let hang: { release?: () => void; entered?: () => void } = {};

beforeAll(async () => {
  pool = await freshPool();
  const wf = defineWorkflow({
    name: "pipeline",
    steps: {
      fetch: { run: async (ctx) => ({ rows: (ctx.input as { rows: number }).rows }) },
      transform: {
        deps: ["fetch"],
        visibilityMs: 400,
        run: async (ctx) => {
          if (ctx.attempt === 1 && hang.entered) {
            hang.entered(); // the first execution "crashes" here
            await new Promise<void>((r) => (hang.release = r));
          }
          return { rows: (ctx.deps.fetch as { rows: number }).rows * 2, by: ctx.attempt };
        },
      },
      load: { deps: ["transform"], run: async (ctx) => ({ loaded: (ctx.deps.transform as { rows: number }).rows }) },
    },
  });
  cad = createCadence(pool, [wf]);
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await pool.query("TRUNCATE cadence_steps, cadence_runs, bb_jobs, bb_attempts CASCADE");
  hang = {};
});

describe("INV-20 crash recovery", () => {
  it("a worker crashing mid-step: the run finishes, only the interrupted step re-runs", async () => {
    const entered = new Promise<void>((r) => (hang.entered = r));
    const a = cadenceWorker(pool, cad);
    const run = await cad.start("pipeline", { rows: 21 });
    await entered;
    a.crash(); // like kill -9: no completion, no failure, heartbeats stop
    const b = cadenceWorker(pool, cad);
    await until(async () => (await getRun(pool, run.id))!.state === "succeeded");
    await b.stop();
    hang.release?.();
    const got = await getRun(pool, run.id);
    expect(got!.output).toEqual({ load: { loaded: 42 } });
    expect(got!.steps.map((s) => [s.step, s.executions])).toEqual([
      ["fetch", 1],
      ["transform", 2],
      ["load", 1],
    ]);
    const t = got!.steps.find((s) => s.step === "transform")!;
    expect((t.output as { by: number }).by).toBe(2);
    expect((await listAttempts(pool, t.jobId!)).map((x) => x.outcome)).toEqual(["lease_expired", "succeeded"]);
  });

  it("INV-19: the crashed worker coming back late cannot overwrite the step or enqueue twice", async () => {
    const run = await cad.start("pipeline", { rows: 5 });
    // Finish 'fetch' by hand through the real hook, then claim 'transform' as a worker that will stall.
    const [f] = await claim(pool, { queues: [STEP_QUEUE], workerId: "manual" });
    await complete(pool, f!, { rows: 5 }, cad.queue.onSuccess);
    const [stale] = await claim(pool, { queues: [STEP_QUEUE], workerId: "zombie" });
    expect(stale).toBeDefined();
    await pool.query("UPDATE bb_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [stale!.id]);
    const b = cadenceWorker(pool, cad);
    await until(async () => (await getRun(pool, run.id))!.state === "succeeded");
    await b.stop();
    // The zombie finally tries to complete with a different output, through the real hook.
    await expect(complete(pool, stale!, { rows: -1, by: 99 }, cad.queue.onSuccess)).rejects.toBeInstanceOf(LeaseLost);
    const got = await getRun(pool, run.id);
    expect(got!.steps.find((s) => s.step === "transform")!.output).toEqual({ rows: 10, by: 2 });
    expect((await pool.query("SELECT count(*)::int n FROM bb_jobs WHERE queue = $1", [STEP_QUEUE])).rows[0].n).toBe(3);
    await expect(pool.query("UPDATE cadence_steps SET output = '1' WHERE run_id = $1 AND step = 'transform'", [run.id])).rejects.toThrow(/already succeeded/);
  });

  it("the reconciler repairs a pending step whose dependencies are done but which has no job", async () => {
    const run = await cad.start("pipeline", { rows: 1 });
    // Simulate a lost fan-out (cannot happen through the API; this is defence in depth).
    await pool.query("ALTER TABLE cadence_steps DISABLE TRIGGER cadence_steps_guard");
    await pool.query("UPDATE bb_jobs SET state = 'running', attempts = 1, lease_token = gen_random_uuid(), lease_expires_at = now() + interval '1 minute' WHERE queue = $1", [STEP_QUEUE]);
    await pool.query("UPDATE bb_jobs SET state = 'succeeded', lease_token = NULL, lease_expires_at = NULL, finished_at = now() WHERE queue = $1", [STEP_QUEUE]);
    await pool.query("UPDATE cadence_steps SET state = 'succeeded', output = '{\"rows\":1}' WHERE run_id = $1 AND step = 'fetch'", [run.id]);
    await pool.query("ALTER TABLE cadence_steps ENABLE TRIGGER cadence_steps_guard");
    expect((await cad.reconcile()).repaired).toBe(1);
    const b = cadenceWorker(pool, cad);
    await until(async () => (await getRun(pool, run.id))!.state === "succeeded");
    await b.stop();
    await sleep(10);
  });
});
