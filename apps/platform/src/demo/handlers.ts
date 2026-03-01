import { PermanentError, type Pool, type QueueConfig } from "@backbeat/core";
import { defineWorkflow, type Workflow } from "@backbeat/cadence";
import { emit } from "@backbeat/knock";

const sleep = (ms: number, signal?: AbortSignal) =>
  new Promise<void>((resolve, reject) => {
    const t = setTimeout(resolve, ms);
    signal?.addEventListener("abort", () => (clearTimeout(t), reject(signal.reason)));
  });
const between = (a: number, b: number) => a + Math.random() * (b - a);

/** Demo and drill queues. Each simulates work; nothing leaves the machine. */
export function demoQueues(pool: Pool): Record<string, QueueConfig> {
  return {
    emails: {
      concurrency: 8,
      handler: async (job, ctx) => {
        await sleep(between(20, 200), ctx.signal);
        if (Math.random() < 0.1) throw new Error("simulated SMTP 451: try again later");
        return { delivered: true, to: (job.payload as { to?: string }).to ?? "demo@example.test" };
      },
    },
    reports: {
      concurrency: 2,
      handler: async (job, ctx) => {
        await sleep(between(400, 1500), ctx.signal);
        return { rows: Math.floor(between(100, 5000)), kind: job.kind };
      },
    },
    flaky: {
      concurrency: 4,
      handler: async (job, ctx) => {
        await sleep(between(10, 50), ctx.signal);
        const p = job.payload as { failRate?: number; permanent?: boolean };
        if (p.permanent) throw new PermanentError("simulated validation error: unknown customer");
        if (Math.random() < (p.failRate ?? 0.7)) throw new Error("simulated upstream 503");
        return { ok: true };
      },
    },
    // Used by the failure drills: records every execution so a drill can count runs per job.
    drill: {
      concurrency: Number(process.env.DRILL_CONCURRENCY ?? 8),
      handler: async (job, ctx) => {
        await pool.query("INSERT INTO drill_effects (job_id, worker, attempt) VALUES ($1, $2, $3)", [job.id, ctx.workerId, job.attempts]);
        await sleep((job.payload as { ms?: number }).ms ?? 50, ctx.signal);
        return { ok: true };
      },
    },
  };
}

const stepSleep = (lo: number, hi: number) => (ctx: { signal: AbortSignal }) => sleep(between(lo, hi), ctx.signal);

/** Demo workflows. Steps are idempotent by construction: they key side effects on ctx.idempotencyKey. */
export function demoWorkflows(pool: Pool): Array<Workflow<any>> {
  const orderFulfilment = defineWorkflow<{ order: string; amount: number; failRate?: number }>({
    name: "order-fulfilment",
    description: "reserve stock → charge → ship and send a receipt → close (emits a signed payment.succeeded webhook)",
    steps: {
      "reserve-stock": { run: async (ctx) => (await stepSleep(50, 300)(ctx), { reserved: true, order: ctx.input.order }) },
      charge: {
        deps: ["reserve-stock"],
        maxAttempts: 4,
        backoff: { kind: "exponential", baseMs: 500, capMs: 5000, jitter: "full" },
        run: async (ctx) => {
          await stepSleep(100, 400)(ctx);
          if (Math.random() < (ctx.input.failRate ?? 0)) throw new Error("simulated card processor timeout");
          // A stable event id makes the emission idempotent if this step runs twice (INV-20).
          const ev = await emit(pool, { type: "payment.succeeded", id: `evt_${ctx.runId}_charge`, data: { order: ctx.input.order, amount: ctx.input.amount, currency: "GBP" } });
          return { charged: ctx.input.amount, eventId: ev.id };
        },
      },
      ship: { deps: ["charge"], run: async (ctx) => (await stepSleep(200, 800)(ctx), { tracking: `TRK-${ctx.runId.slice(4, 12).toUpperCase()}` }) },
      "send-receipt": { deps: ["charge"], run: async (ctx) => (await stepSleep(50, 200)(ctx), { sent: true }) },
      close: { deps: ["ship", "send-receipt"], run: async (ctx) => ({ order: ctx.input.order, tracking: (ctx.deps.ship as { tracking: string }).tracking }) },
    },
  });
  const nightlyReport = defineWorkflow<{ day: string; failRate?: number }>({
    name: "nightly-report",
    description: "extract → (aggregate revenue, aggregate refunds) → publish",
    steps: {
      extract: { run: async (ctx) => (await stepSleep(100, 500)(ctx), { rows: Math.floor(between(1000, 9000)) }) },
      "aggregate-revenue": { deps: ["extract"], run: async (ctx) => (await stepSleep(100, 500)(ctx), { total: Math.floor((ctx.deps.extract as { rows: number }).rows * 12.5) }) },
      "aggregate-refunds": {
        deps: ["extract"],
        maxAttempts: 2,
        backoff: { kind: "fixed", baseMs: 300, capMs: 300, jitter: "none" },
        run: async (ctx) => {
          await stepSleep(100, 300)(ctx);
          if (Math.random() < (ctx.input.failRate ?? 0)) throw new Error("simulated warehouse query cancelled");
          return { total: Math.floor((ctx.deps.extract as { rows: number }).rows * 0.8) };
        },
      },
      publish: { deps: ["aggregate-revenue", "aggregate-refunds"], run: async (ctx) => ({ day: ctx.input.day, net: (ctx.deps["aggregate-revenue"] as { total: number }).total - (ctx.deps["aggregate-refunds"] as { total: number }).total }) },
    },
  });
  // Used by the workflow drill: three sequential steps, each recording its executions.
  const drillChain = defineWorkflow<{ ms: number }>({
    name: "drill-chain",
    description: "a → b → c, each step sleeps; used by npm run drill:workflow",
    steps: Object.fromEntries(
      ["a", "b", "c"].map((s, i, all) => [
        s,
        {
          deps: i ? [all[i - 1]!] : [],
          visibilityMs: 2000,
          maxAttempts: 10,
          backoff: { kind: "fixed" as const, baseMs: 100, capMs: 100, jitter: "none" as const },
          run: async (ctx: { input: { ms: number }; signal: AbortSignal; runId: string; step: string }) => {
            await sleep(ctx.input.ms, ctx.signal);
            return { step: ctx.step, at: Date.now() };
          },
        },
      ]),
    ),
  });
  return [orderFulfilment, nightlyReport, drillChain];
}
