import { afterAll, beforeEach, describe, expect, it } from "vitest";
import type { Pool } from "@backbeat/core";
import { attemptsOf, Coordinator, getTask, RailyardWorker, readResource, submit, taskCounts, type Task } from "../src/index.js";
import { freshPool, sleep, until } from "./helpers.js";

let pool: Pool;
beforeEach(async () => {
  pool?.end().catch(() => undefined);
  pool = await freshPool();
});
afterAll(async () => pool?.end());

/** Deterministic pseudo-random so a failing run can be replayed. */
function rng(seed: number): () => number {
  let s = seed >>> 0;
  return () => ((s = (Math.imul(s, 1664525) + 1013904223) >>> 0) / 2 ** 32);
}

describe("crash simulation", () => {
  it("workers are killed at random while 60 tasks run: every task still succeeds, fenced and recorded exactly once", async () => {
    const rand = rng(20261217);
    const TASKS = 60;
    const coords = [new Coordinator({ pool, intervalMs: 30, workerTimeoutMs: 350 }).start(), new Coordinator({ pool, intervalMs: 45, workerTimeoutMs: 350 }).start()];
    const executions = new Map<number, number>(); // handler starts per task, including attempts that were killed
    let serial = 0;
    const alive: RailyardWorker[] = [];
    const all: RailyardWorker[] = [];
    const spawn = async (): Promise<void> => {
      const w = new RailyardWorker({
        pool,
        id: `w${serial++}`,
        capacity: 3,
        pollMs: 10,
        heartbeatMs: 80,
        handlers: {
          work: async (ctx) => {
            executions.set(ctx.task.id, (executions.get(ctx.task.id) ?? 0) + 1);
            await sleep(40 + Math.floor(rand() * 160));
            await ctx.fencedWrite(`out:${ctx.task.id}`, { worker: ctx.workerId, token: ctx.token });
            return { worker: ctx.workerId, token: ctx.token };
          },
        },
      });
      await w.start();
      alive.push(w);
      all.push(w);
    };
    for (let i = 0; i < 3; i++) await spawn();
    for (let i = 0; i < TASKS; i++) await submit(pool, { kind: "work", leaseMs: 300, maxAttempts: 100 });

    let kills = 0;
    let overCapacity = 0;
    const chaos = (async () => {
      while ((await taskCounts(pool)).succeeded < TASKS) {
        await sleep(120 + Math.floor(rand() * 120));
        const victim = alive.splice(Math.floor(rand() * alive.length), 1)[0];
        if (victim) {
          victim.crash(); // kill -9: no complete, no release
          kills++;
        }
        await spawn(); // the "machine" is replaced under a new id
        const per = await pool.query("SELECT count(*)::int n FROM ry_tasks WHERE state='assigned' GROUP BY assigned_worker");
        if (per.rows.some((r) => r.n > 3)) overCapacity++;
      }
    })();
    await until(async () => (await taskCounts(pool)).succeeded === TASKS, 90_000, 50);
    await chaos;

    // 1. every task finished, none failed or left behind
    expect(await taskCounts(pool)).toEqual({ pending: 0, assigned: 0, succeeded: TASKS, failed: 0 });
    // 2. the chaos did something: workers died and work was reassigned
    expect(kills).toBeGreaterThanOrEqual(3);
    const tasks: Task[] = await Promise.all((await pool.query("SELECT id FROM ry_tasks ORDER BY id")).rows.map((r) => getTask(pool, Number(r.id))));
    const reran = tasks.filter((t) => t.attempts > 1).length;
    expect(reran).toBeGreaterThan(0);
    // 3. per task: tokens strictly increase, exactly one attempt succeeded, it is the last, and every earlier one expired
    for (const t of tasks) {
      const att = await attemptsOf(pool, t.id);
      expect(att.length).toBe(t.attempts);
      expect(att.filter((a) => a.outcome === "succeeded")).toHaveLength(1);
      expect(att[att.length - 1]?.outcome).toBe("succeeded");
      expect(att.slice(0, -1).every((a) => a.outcome === "lease_expired")).toBe(true);
      const toks = att.map((a) => a.fenceToken);
      expect(toks).toEqual([...toks].sort((a, b) => a - b));
      expect(new Set(toks).size).toBe(toks.length);
      // 4. the stored result and the fenced resource both belong to the attempt that won
      const win = att[att.length - 1] as { worker: string; fenceToken: number };
      expect(t.result).toEqual({ worker: win.worker, token: win.fenceToken });
      const res = await readResource(pool, `out:${t.id}`);
      expect(res?.lastToken).toBe(win.fenceToken);
    }
    // 5. at-least-once: handlers ran at least as often as attempts that reached a worker that survived to start them
    for (const t of tasks) expect(executions.get(t.id) ?? 0).toBeGreaterThanOrEqual(1);
    expect(overCapacity).toBe(0);

    await Promise.all(coords.map((c) => c.stop()));
    await Promise.all(all.filter((w) => !w.isCrashed).map((w) => w.stop()));
    console.log(`crash simulation: ${kills} workers killed, ${reran}/${TASKS} tasks re-run, ${[...executions.values()].reduce((a, b) => a + b, 0)} handler starts`);
  }, 120_000);

  it("a task that kills every worker that touches it ends failed after max attempts, others are unaffected", async () => {
    const coord = new Coordinator({ pool, intervalMs: 20, workerTimeoutMs: 300 }).start();
    let serial = 0;
    const live: RailyardWorker[] = [];
    const spawn = async () => {
      const w = new RailyardWorker({
        pool,
        id: `p${serial++}`,
        capacity: 2,
        pollMs: 10,
        heartbeatMs: 60,
        handlers: {
          poison: async () => {
            w.crash(); // the machine dies as soon as it starts this task
            await new Promise(() => undefined);
          },
          fine: async () => "ok",
        },
      });
      await w.start();
      live.push(w);
    };
    await spawn();
    const bad = await submit(pool, { kind: "poison", leaseMs: 200, maxAttempts: 3 });
    const good = await submit(pool, { kind: "fine", leaseMs: 200 });
    await until(async () => {
      if (live.every((w) => w.isCrashed)) await spawn(); // keep replacing dead machines
      return (await getTask(pool, bad.id)).state === "failed" && (await getTask(pool, good.id)).state === "succeeded";
    }, 30_000, 40);
    const f = await getTask(pool, bad.id);
    expect(f.attempts).toBe(3);
    expect((await attemptsOf(pool, bad.id)).map((a) => a.outcome)).toEqual(["lease_expired", "lease_expired", "lease_expired"]);
    await coord.stop();
    await Promise.all(live.filter((w) => !w.isCrashed).map((w) => w.stop()));
  }, 60_000);
});
