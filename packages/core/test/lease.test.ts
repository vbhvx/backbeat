import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { claim, complete, enqueue, fail, getJob, heartbeat, LeaseLost, listAttempts, reapExpired, type Pool } from "../src/index.js";
import { expireLease, freshPool } from "./helpers.js";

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

const noDelay = { kind: "fixed" as const, baseMs: 0, capMs: 0, jitter: "none" as const };

describe("INV-2 fencing", () => {
  it("a stale worker cannot complete, fail or heartbeat after its lease was taken over", async () => {
    await enqueue(pool, { queue: "f", kind: "k", backoff: noDelay });
    const [a] = await claim(pool, { queues: ["f"], workerId: "A" });
    await expireLease(pool, a!.id);
    expect((await reapExpired(pool)).retried).toBe(1);
    const [b] = await claim(pool, { queues: ["f"], workerId: "B" });
    expect(b!.id).toBe(a!.id);
    expect(b!.leaseToken).not.toBe(a!.leaseToken);

    await expect(complete(pool, a!, { from: "A" })).rejects.toBeInstanceOf(LeaseLost);
    await expect(fail(pool, a!, "A failed")).rejects.toBeInstanceOf(LeaseLost);
    await expect(heartbeat(pool, a!)).rejects.toBeInstanceOf(LeaseLost);

    await complete(pool, b!, { from: "B" });
    const j = await getJob(pool, a!.id);
    expect(j!.state).toBe("succeeded");
    expect(j!.result).toEqual({ from: "B" });
    expect(j!.attempts).toBe(2);
  });

  it("a stale worker's success hook never runs", async () => {
    await enqueue(pool, { queue: "f", kind: "k", backoff: noDelay });
    const [a] = await claim(pool, { queues: ["f"], workerId: "A" });
    await expireLease(pool, a!.id);
    await reapExpired(pool);
    let ran = false;
    await expect(
      complete(pool, a!, null, async () => {
        ran = true;
      }),
    ).rejects.toBeInstanceOf(LeaseLost);
    expect(ran).toBe(false);
  });

  it("a hook that throws rolls the completion back; the job is still running under the same lease", async () => {
    await enqueue(pool, { queue: "f", kind: "k" });
    const [a] = await claim(pool, { queues: ["f"], workerId: "A" });
    await expect(
      complete(pool, a!, 1, async (tx) => {
        await tx.query("SELECT 1");
        throw new Error("hook boom");
      }),
    ).rejects.toThrow("hook boom");
    const j = await getJob(pool, a!.id);
    expect(j!.state).toBe("running");
    expect(j!.leaseToken).toBe(a!.leaseToken);
  });

  it("heartbeat extends the lease", async () => {
    await enqueue(pool, { queue: "f", kind: "k", visibilityMs: 1000 });
    const [a] = await claim(pool, { queues: ["f"], workerId: "A" });
    await new Promise((r) => setTimeout(r, 300));
    const exp = await heartbeat(pool, a!);
    expect(exp.getTime()).toBeGreaterThan(a!.leaseExpiresAt.getTime());
  });
});

describe("INV-3 at-least-once via lease expiry", () => {
  it("an abandoned job (worker died) is redelivered after its visibility timeout and then completes", async () => {
    const e = await enqueue(pool, { queue: "alo", kind: "k", visibilityMs: 300, backoff: noDelay });
    const [a] = await claim(pool, { queues: ["alo"], workerId: "dead-worker" });
    expect(a!.id).toBe(e.id);
    // Not expired yet: nothing to reap, nothing to claim.
    expect((await reapExpired(pool)).retried).toBe(0);
    expect(await claim(pool, { queues: ["alo"], workerId: "B" })).toEqual([]);
    await new Promise((r) => setTimeout(r, 400)); // real clock: the lease runs out
    expect((await reapExpired(pool)).retried).toBe(1);
    const [b] = await claim(pool, { queues: ["alo"], workerId: "B" });
    expect(b!.id).toBe(e.id);
    await complete(pool, b!);
    const attempts = await listAttempts(pool, e.id);
    expect(attempts.map((x) => [x.worker, x.outcome])).toEqual([
      ["dead-worker", "lease_expired"],
      ["B", "succeeded"],
    ]);
  });

  it("INV-5: lease expiry counts as an attempt, so a job that always crashes its worker ends dead", async () => {
    const e = await enqueue(pool, { queue: "poison", kind: "k", maxAttempts: 3, backoff: noDelay });
    for (let i = 1; i <= 3; i++) {
      const [j] = await claim(pool, { queues: ["poison"], workerId: `w${i}` });
      expect(j!.attempts).toBe(i);
      await expireLease(pool, j!.id);
      await reapExpired(pool);
    }
    const j = await getJob(pool, e.id);
    expect(j!.state).toBe("dead");
    expect(j!.attempts).toBe(3);
    expect(await claim(pool, { queues: ["poison"], workerId: "w" })).toEqual([]);
  });

  it("concurrent reapers never double-process an expired lease", async () => {
    for (let i = 0; i < 50; i++) await enqueue(pool, { queue: "reap", kind: "k", backoff: noDelay });
    const jobs = await claim(pool, { queues: ["reap"], workerId: "w", limit: 50 });
    await pool.query("UPDATE bb_jobs SET lease_expires_at = now() - interval '1 second'");
    const rs = await Promise.all(Array.from({ length: 8 }, () => reapExpired(pool)));
    expect(rs.reduce((n, r) => n + r.retried, 0)).toBe(jobs.length);
    const a = await pool.query("SELECT count(*)::int AS n FROM bb_attempts WHERE outcome = 'lease_expired'");
    expect(a.rows[0].n).toBe(50);
  });
});
