import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { enqueue, enqueueMany, getJob, listAttempts, PermanentError, silentLogger, Worker, type Pool, type QueueConfig } from "../src/index.js";
import { freshPool, sleep, until } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool(40);
  await pool.query("CREATE TABLE holders (job_id bigint PRIMARY KEY, worker text)");
  await pool.query("CREATE TABLE effects (job_id bigint, worker text, at timestamptz DEFAULT clock_timestamp())");
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await pool.query("TRUNCATE bb_jobs, bb_attempts, holders, effects RESTART IDENTITY CASCADE");
});

const fast = { kind: "fixed" as const, baseMs: 20, capMs: 20, jitter: "none" as const };
const worker = (queues: Record<string, QueueConfig>, extra: Partial<ConstructorParameters<typeof Worker>[0]> = {}) =>
  new Worker({ pool, queues, pollMs: 20, reapIntervalMs: 100, scheduler: false, log: silentLogger, ...extra });

async function states(queue: string): Promise<Record<string, number>> {
  const r = await pool.query("SELECT state, count(*)::int AS n FROM bb_jobs WHERE queue = $1 GROUP BY state", [queue]);
  return Object.fromEntries(r.rows.map((x) => [x.state, x.n]));
}

describe("Worker runtime", () => {
  it("runs handlers and stores results", async () => {
    const ids = await enqueueMany(pool, Array.from({ length: 50 }, (_, i) => ({ queue: "w1", kind: "double", payload: { n: i } })));
    const w = worker({ w1: { concurrency: 8, handler: async (j) => ({ out: (j.payload as { n: number }).n * 2 }) } }).start();
    await until(async () => (await states("w1")).succeeded === 50);
    await w.stop();
    expect((await getJob(pool, ids[7]!))!.result).toEqual({ out: 14 });
  });

  it("INV-1 at runtime: 4 workers x 8 slots over 600 jobs, no two handlers ever run the same job at once", async () => {
    await enqueueMany(pool, Array.from({ length: 600 }, () => ({ queue: "hold", kind: "k" })));
    let overlaps = 0;
    const cfg = (name: string): QueueConfig => ({
      concurrency: 8,
      handler: async (j) => {
        try {
          await pool.query("INSERT INTO holders (job_id, worker) VALUES ($1, $2)", [j.id, name]); // PK: a second holder fails here
        } catch {
          overlaps++;
          throw new Error("overlap");
        }
        await sleep(Math.random() * 5);
        await pool.query("DELETE FROM holders WHERE job_id = $1", [j.id]);
      },
    });
    const ws = ["A", "B", "C", "D"].map((n) => worker({ hold: cfg(n) }, { id: n }).start());
    await until(async () => (await states("hold")).succeeded === 600, 60_000);
    await Promise.all(ws.map((w) => w.stop()));
    expect(overlaps).toBe(0);
    const a = await pool.query("SELECT count(*)::int AS n, max(attempt) AS m FROM bb_attempts");
    expect(a.rows[0]).toEqual({ n: 600, m: 1 });
    expect(ws.filter((w) => w.stats.succeeded > 0).length).toBeGreaterThan(1);
  });

  it("INV-4/INV-5: retries a failing handler with backoff, then dead-letters it", async () => {
    const e = await enqueue(pool, { queue: "w2", kind: "flaky", maxAttempts: 4, backoff: fast });
    const w = worker({ w2: { handler: async () => Promise.reject(new Error("provider 503")) } }).start();
    await until(async () => (await getJob(pool, e.id))!.state === "dead");
    await w.stop();
    const att = await listAttempts(pool, e.id);
    expect(att.map((a) => a.outcome)).toEqual(["failed", "failed", "failed", "failed"]);
    expect(att[0]!.error).toBe("Error: provider 503");
    for (let i = 1; i < att.length; i++) expect(att[i]!.startedAt.getTime() - att[i - 1]!.finishedAt!.getTime()).toBeGreaterThanOrEqual(15);
  });

  it("succeeds on a later attempt", async () => {
    const e = await enqueue(pool, { queue: "w3", kind: "flaky", maxAttempts: 5, backoff: fast });
    const w = worker({ w3: { handler: async (_j, ctx) => (ctx.attempt < 3 ? Promise.reject(new Error("not yet")) : "ok") } }).start();
    await until(async () => (await getJob(pool, e.id))!.state === "succeeded");
    await w.stop();
    expect((await getJob(pool, e.id))!.attempts).toBe(3);
  });

  it("PermanentError skips the remaining attempts", async () => {
    const e = await enqueue(pool, { queue: "w4", kind: "k", maxAttempts: 9 });
    const w = worker({ w4: { handler: async () => Promise.reject(new PermanentError("invalid address")) } }).start();
    await until(async () => (await getJob(pool, e.id))!.state === "dead");
    await w.stop();
    expect((await getJob(pool, e.id))!.attempts).toBe(1);
  });

  it("handler timeout fails the attempt and aborts the handler's signal", async () => {
    const e = await enqueue(pool, { queue: "w5", kind: "k", maxAttempts: 1 });
    let aborted = false;
    const w = worker({
      w5: {
        timeoutMs: 100,
        handler: async (_j, ctx) => {
          ctx.signal.addEventListener("abort", () => (aborted = true));
          await sleep(10_000);
        },
      },
    }).start();
    await until(async () => (await getJob(pool, e.id))!.state === "dead");
    await w.stop(100);
    expect(aborted).toBe(true);
    expect((await getJob(pool, e.id))!.lastError).toMatch(/timed out after 100 ms/);
  });

  it("heartbeats keep a long job's lease alive past its visibility timeout", async () => {
    const e = await enqueue(pool, { queue: "w6", kind: "k", visibilityMs: 300 });
    const w = worker({ w6: { handler: async () => sleep(1200) } }).start();
    await until(async () => (await getJob(pool, e.id))!.state === "succeeded");
    await w.stop();
    expect((await listAttempts(pool, e.id)).length).toBe(1); // never reaped, never redelivered
  });

  it("onSuccess runs in the completion transaction", async () => {
    const e = await enqueue(pool, { queue: "w7", kind: "k" });
    const w = worker({
      w7: {
        handler: async () => "r",
        onSuccess: async (tx, job, result) => {
          await tx.query("INSERT INTO effects (job_id, worker) VALUES ($1, $2)", [job.id, String(result)]);
        },
      },
    }).start();
    await until(async () => (await getJob(pool, e.id))!.state === "succeeded");
    await w.stop();
    expect((await pool.query("SELECT worker FROM effects")).rows).toEqual([{ worker: "r" }]);
  });

  it("INV-3: a worker that crashes mid-job loses nothing; another worker re-runs it", async () => {
    const e = await enqueue(pool, { queue: "w8", kind: "k", visibilityMs: 300, backoff: fast });
    const started = new Promise<void>((resolve) => {
      const a = worker({
        w8: {
          handler: async (j) => {
            await pool.query("INSERT INTO effects (job_id, worker) VALUES ($1, 'A')", [j.id]);
            resolve();
            await sleep(60_000); // A "dies" here
          },
        },
      }).start();
      setTimeout(() => void 0, 0);
      (globalThis as { __a?: Worker }).__a = a;
    });
    await started;
    (globalThis as { __a?: Worker }).__a!.crash();
    const b = worker({ w8: { handler: async (j) => pool.query("INSERT INTO effects (job_id, worker) VALUES ($1, 'B')", [j.id]).then(() => "done") } }).start();
    await until(async () => (await getJob(pool, e.id))!.state === "succeeded");
    await b.stop();
    const eff = await pool.query("SELECT worker FROM effects ORDER BY at");
    expect(eff.rows.map((r) => r.worker)).toEqual(["A", "B"]); // at-least-once: run twice, completed once
    expect((await listAttempts(pool, e.id)).map((a) => a.outcome)).toEqual(["lease_expired", "succeeded"]);
  });

  it("INV-3 property: 300 jobs through workers that crash at random all finish, each run at least once", async () => {
    await enqueueMany(pool, Array.from({ length: 300 }, () => ({ queue: "chaos", kind: "k", visibilityMs: 250, maxAttempts: 20, backoff: fast })));
    const cfg: QueueConfig = {
      concurrency: 6,
      handler: async (j) => {
        await pool.query("INSERT INTO effects (job_id, worker) VALUES ($1, 'x')", [j.id]);
        await sleep(Math.random() * 20);
      },
    };
    const live: Worker[] = [];
    let crashes = 0;
    for (let i = 0; i < 3; i++) live.push(worker({ chaos: cfg }).start());
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline && (await states("chaos")).succeeded !== 300) {
      await sleep(150);
      if (crashes < 8) {
        live.splice(Math.floor(Math.random() * live.length), 1)[0]!.crash();
        crashes++;
        live.push(worker({ chaos: cfg }).start());
      }
    }
    await Promise.all(live.map((w) => w.stop()));
    expect(await states("chaos")).toEqual({ succeeded: 300 });
    const r = await pool.query("SELECT count(DISTINCT job_id)::int AS jobs, count(*)::int AS runs FROM effects");
    expect(r.rows[0].jobs).toBe(300);
    expect(r.rows[0].runs).toBeGreaterThanOrEqual(300);
  });

  it("minClaim batches claims and still drains every job", async () => {
    await enqueueMany(pool, Array.from({ length: 400 }, () => ({ queue: "mc", kind: "k" })));
    const w = worker({ mc: { concurrency: 16, batch: 16, minClaim: 8, handler: async () => sleep(Math.random() * 3) } }).start();
    await until(async () => (await states("mc")).succeeded === 400);
    await w.stop();
    // Fewer claim round trips than jobs: claims came in groups.
    const groups = await pool.query("SELECT count(DISTINCT a.started_at)::int n FROM bb_attempts a JOIN bb_jobs j ON j.id = a.job_id WHERE j.queue = 'mc'");
    expect(groups.rows[0].n).toBeLessThan(400 / 4);
  });

  it("does not claim from a paused queue", async () => {
    const { setQueuePaused } = await import("../src/index.js");
    await setQueuePaused(pool, "w9", true);
    const e = await enqueue(pool, { queue: "w9", kind: "k" });
    const w = worker({ w9: { handler: async () => "ok" } }).start();
    await sleep(300);
    expect((await getJob(pool, e.id))!.state).toBe("available");
    await setQueuePaused(pool, "w9", false);
    await until(async () => (await getJob(pool, e.id))!.state === "succeeded");
    await w.stop();
  });
});
