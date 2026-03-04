import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { backoffDelay, cancel, claim, complete, enqueue, fail, getJob, InvalidState, listAttempts, requeue, requeueDead, type BackoffPolicy, type Pool } from "../src/index.js";
import { freshPool } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool();
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await pool.query("TRUNCATE bb_jobs, bb_attempts RESTART IDENTITY CASCADE");
});

async function makeDue(id: string) {
  await pool.query("UPDATE bb_jobs SET run_at = now() WHERE id = $1", [id]);
}

describe("INV-4 retry and backoff schedule (database)", () => {
  it("each failure schedules the next attempt exactly backoff(n) after the failure, then dead-letters", async () => {
    const policy: BackoffPolicy = { kind: "exponential", baseMs: 10_000, capMs: 50_000, jitter: "none" };
    const e = await enqueue(pool, { queue: "r", kind: "k", maxAttempts: 5, backoff: policy });
    const gaps: number[] = [];
    for (let n = 1; n <= 5; n++) {
      await makeDue(e.id);
      const [j] = await claim(pool, { queues: ["r"], workerId: "w" });
      expect(j!.attempts).toBe(n);
      const out = await fail(pool, j!, `failure ${n}`);
      const row = (await pool.query("SELECT run_at, updated_at, state FROM bb_jobs WHERE id = $1", [e.id])).rows[0];
      if (n < 5) {
        expect(out.state).toBe("available");
        gaps.push(row.run_at.getTime() - row.updated_at.getTime()); // both set by now() in the same statement
      } else {
        expect(out.state).toBe("dead");
        expect(row.state).toBe("dead");
      }
    }
    expect(gaps).toEqual([10_000, 20_000, 40_000, 50_000]);
    expect(gaps).toEqual([1, 2, 3, 4].map((n) => backoffDelay(policy, n)));
  });

  it("full jitter: every scheduled delay is inside [0, ceiling]", async () => {
    const policy: BackoffPolicy = { kind: "exponential", baseMs: 1000, capMs: 8000, jitter: "full" };
    for (let i = 0; i < 20; i++) {
      const e = await enqueue(pool, { queue: "j", kind: "k", maxAttempts: 10, backoff: policy });
      for (let n = 1; n <= 5; n++) {
        await makeDue(e.id);
        const [j] = await claim(pool, { queues: ["j"], workerId: "w" });
        const out = await fail(pool, j!, "x");
        expect(out.delayMs).toBeGreaterThanOrEqual(0);
        expect(out.delayMs).toBeLessThanOrEqual(Math.min(8000, 1000 * 2 ** (n - 1)));
      }
    }
  });

  it("a failed job is not claimable before its run_at", async () => {
    const e = await enqueue(pool, { queue: "r2", kind: "k", backoff: { kind: "fixed", baseMs: 60_000, capMs: 60_000, jitter: "none" } });
    const [j] = await claim(pool, { queues: ["r2"], workerId: "w" });
    await fail(pool, j!, "x");
    expect(await claim(pool, { queues: ["r2"], workerId: "w" })).toEqual([]);
    await makeDue(e.id);
    expect((await claim(pool, { queues: ["r2"], workerId: "w" })).length).toBe(1);
  });
});

describe("INV-5 dead letters", () => {
  it("after max attempts the job is dead with its error history, and never claimed", async () => {
    const e = await enqueue(pool, { queue: "d", kind: "k", maxAttempts: 3, backoff: { kind: "fixed", baseMs: 0, capMs: 0, jitter: "none" } });
    for (let n = 1; n <= 3; n++) {
      const [j] = await claim(pool, { queues: ["d"], workerId: "w" });
      await fail(pool, j!, `err ${n}`);
    }
    const j = await getJob(pool, e.id);
    expect(j!.state).toBe("dead");
    expect(j!.lastError).toBe("err 3");
    expect(j!.finishedAt).not.toBeNull();
    expect((await listAttempts(pool, e.id)).map((a) => a.error)).toEqual(["err 1", "err 2", "err 3"]);
    expect(await claim(pool, { queues: ["d"], workerId: "w", limit: 10 })).toEqual([]);
  });

  it("a permanent error dead-letters at once", async () => {
    const e = await enqueue(pool, { queue: "d", kind: "k", maxAttempts: 10 });
    const [j] = await claim(pool, { queues: ["d"], workerId: "w" });
    const out = await fail(pool, j!, "bad input", { permanent: true });
    expect(out.state).toBe("dead");
    expect((await getJob(pool, e.id))!.attempts).toBe(1);
  });

  it("requeue gives a dead job a fresh budget; it can then succeed", async () => {
    const e = await enqueue(pool, { queue: "d", kind: "k", maxAttempts: 2, backoff: { kind: "fixed", baseMs: 0, capMs: 0, jitter: "none" } });
    for (let n = 0; n < 2; n++) await fail(pool, (await claim(pool, { queues: ["d"], workerId: "w" }))[0]!, "x");
    await expect(requeue(pool, String(Number(e.id) + 999))).rejects.toThrow(/not found/);
    const r = await requeue(pool, e.id);
    expect(r.state).toBe("available");
    expect(r.maxAttempts).toBe(4);
    await expect(requeue(pool, e.id)).rejects.toBeInstanceOf(InvalidState);
    const [j] = await claim(pool, { queues: ["d"], workerId: "w" });
    expect(j!.attempts).toBe(3);
    await complete(pool, j!);
    expect((await getJob(pool, e.id))!.state).toBe("succeeded");
  });

  it("bulk requeue and cancel", async () => {
    for (let i = 0; i < 3; i++) {
      await enqueue(pool, { queue: "bulk", kind: "k", maxAttempts: 1 });
      await fail(pool, (await claim(pool, { queues: ["bulk"], workerId: "w" }))[0]!, "x");
    }
    expect(await requeueDead(pool, "bulk")).toBe(3);
    const c = await enqueue(pool, { queue: "bulk2", kind: "k" });
    expect((await cancel(pool, c.id)).state).toBe("cancelled");
    expect(await claim(pool, { queues: ["bulk2"], workerId: "w" })).toEqual([]);
    const [running] = await claim(pool, { queues: ["bulk"], workerId: "w" });
    await expect(cancel(pool, running!.id)).rejects.toBeInstanceOf(InvalidState);
  });
});
