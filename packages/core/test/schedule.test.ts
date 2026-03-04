import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { deleteSchedule, listSchedules, tickSchedules, upsertSchedule, type Pool } from "../src/index.js";
import { freshPool } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool(30);
});
afterAll(async () => {
  await pool.end();
});

describe("INV-9 schedules", () => {
  it("10 concurrent schedulers create exactly one job per fire time", async () => {
    await upsertSchedule(pool, { name: "nightly", queue: "reports", kind: "nightly-report", cron: "0 2 * * *" });
    for (let round = 0; round < 5; round++) {
      // Pretend the fire time has come (deterministic: no waiting for 2 a.m.).
      await pool.query("UPDATE bb_schedules SET next_run_at = now() - interval '1 second' WHERE name = 'nightly'");
      const fired = await Promise.all(Array.from({ length: 10 }, () => tickSchedules(pool)));
      expect(fired.reduce((a, b) => a + b, 0)).toBe(1);
    }
    const n = await pool.query("SELECT count(*)::int AS n, count(DISTINCT idempotency_key)::int AS k FROM bb_jobs WHERE queue = 'reports'");
    expect(n.rows[0]).toEqual({ n: 5, k: 5 });
    const [s] = await listSchedules(pool);
    expect(s!.nextRunAt.getUTCHours()).toBe(2);
    expect(s!.nextRunAt.getTime()).toBeGreaterThan(Date.now());
  });

  it("a fire time that a scheduler already handled is not fired again (same idempotency key)", async () => {
    await upsertSchedule(pool, { name: "dup", queue: "dupq", kind: "k", everyMs: 60_000 });
    await pool.query("UPDATE bb_schedules SET next_run_at = now() - interval '1 second' WHERE name = 'dup'");
    expect(await tickSchedules(pool)).toBe(1);
    await pool.query("UPDATE bb_schedules SET next_run_at = last_run_at WHERE name = 'dup'"); // a scheduler acting on a stale view
    expect(await tickSchedules(pool)).toBe(0);
    expect((await pool.query("SELECT count(*)::int AS n FROM bb_jobs WHERE queue = 'dupq'")).rows[0].n).toBe(1);
  });

  it("interval schedules fire on time with a real clock", async () => {
    await upsertSchedule(pool, { name: "tick", queue: "tickq", kind: "k", everyMs: 1000 });
    await new Promise((r) => setTimeout(r, 1100));
    expect(await tickSchedules(pool)).toBe(1);
    expect(await tickSchedules(pool)).toBe(0);
  });

  it("validates and deletes", async () => {
    await expect(upsertSchedule(pool, { name: "bad", queue: "q", kind: "k", cron: "nope" })).rejects.toThrow();
    await expect(upsertSchedule(pool, { name: "bad", queue: "q", kind: "k", cron: "* * * * *", everyMs: 5000 })).rejects.toThrow(/exactly one/);
    await deleteSchedule(pool, "tick");
    await expect(deleteSchedule(pool, "tick")).rejects.toThrow(/not found/);
  });
});
