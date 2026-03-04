import fc from "fast-check";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { claim, complete, enqueueMany, fail, heartbeat, LeaseLost, reapExpired, setQueuePaused, enqueue, type ClaimedJob, type Pool } from "../src/index.js";
import { expireLease, freshPool } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool(40);
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await pool.query("TRUNCATE bb_jobs, bb_attempts, bb_queues RESTART IDENTITY CASCADE");
});

describe("INV-1 single holder", () => {
  it("16 concurrent claimers over 2,000 jobs: every job is claimed exactly once", async () => {
    const N = 2000;
    await enqueueMany(pool, Array.from({ length: N }, (_, i) => ({ queue: "race", kind: "k", payload: { i } })));
    const seen = new Map<string, string>(); // job id -> worker
    const dupes: string[] = [];
    const claimer = async (w: number) => {
      for (;;) {
        const jobs = await claim(pool, { queues: ["race"], workerId: `w${w}`, limit: 1 + (w % 5) });
        if (jobs.length === 0) return;
        for (const j of jobs) {
          if (seen.has(j.id)) dupes.push(j.id);
          seen.set(j.id, `w${w}`);
          await complete(pool, j);
        }
      }
    };
    await Promise.all(Array.from({ length: 16 }, (_, w) => claimer(w)));
    expect(dupes).toEqual([]);
    expect(seen.size).toBe(N);
    const r = await pool.query("SELECT state, count(*)::int AS n, max(attempts) AS maxa FROM bb_jobs GROUP BY state");
    expect(r.rows).toEqual([{ state: "succeeded", n: N, maxa: 1 }]);
    const a = await pool.query("SELECT count(*)::int AS n FROM bb_attempts");
    expect(a.rows[0].n).toBe(N); // one claim per job, ever
    expect(new Set(seen.values()).size).toBeGreaterThan(1); // the work really was spread
  });

  it("a running job is never handed to a second claimer, however many try", async () => {
    await enqueue(pool, { queue: "one", kind: "k" });
    const results = await Promise.all(Array.from({ length: 30 }, (_, w) => claim(pool, { queues: ["one"], workerId: `w${w}`, limit: 5 })));
    expect(results.flat().length).toBe(1);
  });

  it("does not claim future jobs or paused queues, and claims by priority then run_at", async () => {
    await enqueue(pool, { queue: "p", kind: "later", delayMs: 60_000 });
    const low = await enqueue(pool, { queue: "p", kind: "low", priority: 0 });
    const high = await enqueue(pool, { queue: "p", kind: "high", priority: 10 });
    await setQueuePaused(pool, "p", true);
    expect(await claim(pool, { queues: ["p"], workerId: "w", limit: 10 })).toEqual([]);
    await setQueuePaused(pool, "p", false);
    const got = await claim(pool, { queues: ["p"], workerId: "w", limit: 10 });
    expect(got.map((j) => j.id)).toEqual([high.id, low.id]);
  });

  it("random interleavings of claim / complete / fail / expire / reap never give two valid leases (property)", async () => {
    // Model: a handful of workers repeatedly act on a small pool of jobs in a random order chosen
    // by fast-check. After every step we check the database: each running job has exactly one
    // token, and no worker believes it holds a lease that the database does not agree with.
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.record({ w: fc.integer({ min: 0, max: 3 }), op: fc.constantFrom("claim", "complete", "fail", "expire", "reap", "heartbeat") }), { minLength: 5, maxLength: 40 }),
        async (steps) => {
          await pool.query("TRUNCATE bb_jobs, bb_attempts RESTART IDENTITY CASCADE");
          await enqueueMany(pool, Array.from({ length: 3 }, () => ({ queue: "prop", kind: "k", maxAttempts: 4, backoff: { kind: "fixed", baseMs: 0, capMs: 0, jitter: "none" } })));
          const held: Array<ClaimedJob | undefined> = [undefined, undefined, undefined, undefined];
          for (const s of steps) {
            const mine = held[s.w];
            try {
              if (s.op === "claim" && !mine) held[s.w] = (await claim(pool, { queues: ["prop"], workerId: `w${s.w}`, limit: 1 }))[0];
              else if (s.op === "complete" && mine) {
                held[s.w] = undefined;
                await complete(pool, mine);
              } else if (s.op === "fail" && mine) {
                held[s.w] = undefined;
                await fail(pool, mine, "x");
              } else if (s.op === "heartbeat" && mine) await heartbeat(pool, mine);
              else if (s.op === "expire" && mine) await expireLease(pool, mine.id);
              else if (s.op === "reap") await reapExpired(pool);
            } catch (e) {
              if (!(e instanceof LeaseLost)) throw e;
              held[s.w] = undefined; // a stale worker learns it lost the lease, and nothing was written
            }
            const r = await pool.query("SELECT id::text, lease_token FROM bb_jobs WHERE state = 'running'");
            const valid = new Map(r.rows.map((x) => [x.id as string, x.lease_token as string]));
            const believers = new Map<string, number>();
            for (const h of held) if (h && valid.get(h.id) === h.leaseToken) believers.set(h.id, (believers.get(h.id) ?? 0) + 1);
            for (const n of believers.values()) expect(n).toBe(1);
          }
        },
      ),
      { numRuns: 40 },
    );
  });
});
