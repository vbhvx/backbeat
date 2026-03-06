import { afterAll, beforeEach, describe, expect, it } from "vitest";
import type { Pool } from "@backbeat/core";
import { assignPending, assignedTo, attemptsOf, completeTask, Coordinator, failTask, getTask, reapExpired, registerWorker, StaleToken, submit, taskCounts, workerHeartbeat, RailyardWorker } from "../src/index.js";
import { freshPool, sleep, until } from "./helpers.js";

let pool: Pool;
beforeEach(async () => {
  pool?.end().catch(() => undefined);
  pool = await freshPool();
});
afterAll(async () => pool?.end());

const expire = (id: number) => pool.query("UPDATE ry_tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1 AND state = 'assigned'", [id]);

describe("submit", () => {
  it("is idempotent by key", async () => {
    const a = await submit(pool, { kind: "k", idempotencyKey: "x" });
    const b = await submit(pool, { kind: "k", idempotencyKey: "x" });
    expect(b.id).toBe(a.id);
    expect((await taskCounts(pool)).pending).toBe(1);
  });
  it("50 parallel submits with one key create one task", async () => {
    const ts = await Promise.all([...Array(50)].map(() => submit(pool, { kind: "k", idempotencyKey: "same" })));
    expect(new Set(ts.map((t) => t.id)).size).toBe(1);
  });
});

describe("assignment", () => {
  it("assigns to the least loaded live worker and never past capacity (INV-Y7)", async () => {
    await registerWorker(pool, "w1", 2);
    await registerWorker(pool, "w2", 3);
    for (let i = 0; i < 10; i++) await submit(pool, { kind: "k" });
    expect(await assignPending(pool, { workerTimeoutMs: 5000 })).toBe(5);
    expect((await assignedTo(pool, "w1")).length).toBe(2);
    expect((await assignedTo(pool, "w2")).length).toBe(3);
    expect(await assignPending(pool, { workerTimeoutMs: 5000 })).toBe(0);
    expect((await taskCounts(pool)).pending).toBe(5);
  });

  it("balances: with equal capacity, tasks alternate", async () => {
    await registerWorker(pool, "a", 10);
    await registerWorker(pool, "b", 10);
    for (let i = 0; i < 10; i++) await submit(pool, { kind: "k" });
    await assignPending(pool, { workerTimeoutMs: 5000 });
    expect((await assignedTo(pool, "a")).length).toBe(5);
    expect((await assignedTo(pool, "b")).length).toBe(5);
  });

  it("does not assign to a worker whose heartbeat is stale", async () => {
    await registerWorker(pool, "dead", 5);
    await pool.query("UPDATE ry_workers SET last_heartbeat = now() - interval '1 minute' WHERE id = 'dead'");
    await submit(pool, { kind: "k" });
    expect(await assignPending(pool, { workerTimeoutMs: 3000 })).toBe(0);
  });

  it("delayed tasks are not assigned before their time", async () => {
    await registerWorker(pool, "w", 5);
    await submit(pool, { kind: "k", delayMs: 400 });
    expect(await assignPending(pool, { workerTimeoutMs: 5000 })).toBe(0);
    await sleep(450);
    expect(await assignPending(pool, { workerTimeoutMs: 5000 })).toBe(1);
  });

  it("5 coordinators racing never exceed capacity or double-assign (INV-Y1, INV-Y7)", async () => {
    await registerWorker(pool, "w1", 4);
    await registerWorker(pool, "w2", 4);
    for (let i = 0; i < 40; i++) await submit(pool, { kind: "k" });
    const counts = await Promise.all([...Array(5)].map(() => assignPending(pool, { workerTimeoutMs: 5000 })));
    expect(counts.reduce((a, b) => a + b, 0)).toBe(8);
    const r = await pool.query("SELECT assigned_worker, count(*)::int n, count(DISTINCT fence_token)::int d FROM ry_tasks WHERE state='assigned' GROUP BY 1");
    for (const x of r.rows) expect(x.n).toBe(4);
    expect((await pool.query("SELECT count(*)::int n FROM (SELECT fence_token FROM ry_tasks WHERE state='assigned' GROUP BY 1 HAVING count(*) > 1) q")).rows[0].n).toBe(0);
  });
});

describe("lifecycle and fencing tokens", () => {
  it("complete with the current token succeeds; a second complete is refused", async () => {
    await registerWorker(pool, "w", 1);
    const t = await submit(pool, { kind: "k" });
    await assignPending(pool, { workerTimeoutMs: 5000 });
    const a = await getTask(pool, t.id);
    await completeTask(pool, t.id, a.fenceToken as number, { ok: 1 });
    expect((await getTask(pool, t.id)).state).toBe("succeeded");
    await expect(completeTask(pool, t.id, a.fenceToken as number)).rejects.toBeInstanceOf(StaleToken);
    expect((await attemptsOf(pool, t.id)).map((x) => x.outcome)).toEqual(["succeeded"]);
  });

  it("a reassigned task gets a strictly higher token each time, and the old token is dead (INV-Y2, INV-Y3)", async () => {
    await registerWorker(pool, "w1", 1);
    await registerWorker(pool, "w2", 1);
    const t = await submit(pool, { kind: "k", maxAttempts: 5 });
    const tokens: number[] = [];
    for (let i = 0; i < 4; i++) {
      await assignPending(pool, { workerTimeoutMs: 5000 });
      tokens.push((await getTask(pool, t.id)).fenceToken as number);
      await expire(t.id);
      expect(await reapExpired(pool)).toEqual({ requeued: 1, failed: 0 });
    }
    expect([...tokens].sort((a, b) => a - b)).toEqual(tokens);
    expect(new Set(tokens).size).toBe(4);
    await assignPending(pool, { workerTimeoutMs: 5000 });
    await expect(completeTask(pool, t.id, tokens[0] as number)).rejects.toBeInstanceOf(StaleToken);
    await expect(failTask(pool, t.id, tokens[3] as number, "old")).rejects.toBeInstanceOf(StaleToken);
  });

  it("heartbeat extends only the leases whose token still matches", async () => {
    await registerWorker(pool, "w1", 2);
    const t = await submit(pool, { kind: "k", leaseMs: 60_000 });
    await assignPending(pool, { workerTimeoutMs: 5000 });
    const tok = (await getTask(pool, t.id)).fenceToken as number;
    expect(await workerHeartbeat(pool, "w1", [{ taskId: t.id, token: tok }, { taskId: t.id, token: tok + 99 }])).toEqual([{ taskId: t.id, token: tok }]);
    expect(await workerHeartbeat(pool, "w1", [{ taskId: t.id, token: tok - 1 }])).toEqual([]);
    await expect(workerHeartbeat(pool, "ghost", [])).rejects.toThrow(/not found/);
  });

  it("a poison task that expires every time fails at max attempts instead of looping (INV-Y6)", async () => {
    await registerWorker(pool, "w", 1);
    const t = await submit(pool, { kind: "k", maxAttempts: 3 });
    for (let i = 0; i < 3; i++) {
      expect(await assignPending(pool, { workerTimeoutMs: 5000 })).toBe(1);
      await expire(t.id);
      await reapExpired(pool);
    }
    const f = await getTask(pool, t.id);
    expect(f.state).toBe("failed");
    expect(f.attempts).toBe(3);
    expect(f.lastError).toMatch(/lease expired/);
    expect(await assignPending(pool, { workerTimeoutMs: 5000 })).toBe(0);
    expect((await attemptsOf(pool, t.id)).map((a) => a.outcome)).toEqual(["lease_expired", "lease_expired", "lease_expired"]);
  });

  it("failTask retries until the budget is used, permanent fails at once, terminal states are final (INV-Y8)", async () => {
    await registerWorker(pool, "w", 1);
    const t = await submit(pool, { kind: "k", maxAttempts: 2 });
    await assignPending(pool, { workerTimeoutMs: 5000 });
    await failTask(pool, t.id, (await getTask(pool, t.id)).fenceToken as number, "boom1");
    expect((await getTask(pool, t.id)).state).toBe("pending");
    await assignPending(pool, { workerTimeoutMs: 5000 });
    await failTask(pool, t.id, (await getTask(pool, t.id)).fenceToken as number, "boom2");
    expect((await getTask(pool, t.id)).state).toBe("failed");
    await expect(pool.query("UPDATE ry_tasks SET state = 'pending' WHERE id = $1", [t.id])).rejects.toThrow(/cannot change/);

    const p = await submit(pool, { kind: "k", maxAttempts: 9 });
    await assignPending(pool, { workerTimeoutMs: 5000 });
    await failTask(pool, p.id, (await getTask(pool, p.id)).fenceToken as number, "nope", { permanent: true });
    expect((await getTask(pool, p.id)).state).toBe("failed");
  });
});

describe("coordinator + workers end to end", () => {
  it("runs 40 tasks across 3 workers, each exactly once, never over capacity", async () => {
    const coord = new Coordinator({ pool, intervalMs: 20, workerTimeoutMs: 2000 }).start();
    const running = new Map<string, number>();
    let maxSeen = 0;
    const done: number[] = [];
    const mk = (id: string) =>
      new RailyardWorker({
        pool,
        id,
        capacity: 3,
        pollMs: 10,
        heartbeatMs: 100,
        handlers: {
          work: async (ctx) => {
            const n = (running.get(id) ?? 0) + 1;
            running.set(id, n);
            maxSeen = Math.max(maxSeen, n);
            await sleep(20);
            running.set(id, (running.get(id) ?? 1) - 1);
            done.push(ctx.task.id);
            return { by: id };
          },
        },
      });
    const ws = await Promise.all(["a", "b", "c"].map((id) => mk(id).start()));
    for (let i = 0; i < 40; i++) await submit(pool, { kind: "work", leaseMs: 2000 });
    await until(async () => (await taskCounts(pool)).succeeded === 40);
    expect(done.length).toBe(40);
    expect(new Set(done).size).toBe(40);
    expect(maxSeen).toBeLessThanOrEqual(3);
    const by = new Set((await pool.query("SELECT result->>'by' b FROM ry_tasks")).rows.map((r) => r.b));
    expect(by.size).toBe(3); // work was spread
    await coord.stop();
    await Promise.all(ws.map((w) => w.stop()));
  });

  it("does not run a task again when it finishes while a poll is reading", async () => {
    // Hold back each "my tasks" answer, so the task finishes before the worker sees the list.
    const slow = new Proxy(pool, {
      get(target, prop) {
        if (prop === "query") {
          return async (sql: string, params?: unknown[]) => {
            const r = await target.query(sql, params);
            if (/FROM ry_tasks WHERE state = 'assigned'/.test(sql)) await sleep(60);
            return r;
          };
        }
        const v = Reflect.get(target, prop) as unknown;
        return typeof v === "function" ? (v as (...a: unknown[]) => unknown).bind(target) : v;
      },
    });
    const coord = new Coordinator({ pool, intervalMs: 20, workerTimeoutMs: 2000 }).start();
    let runs = 0;
    const w = await new RailyardWorker({ pool: slow, id: "a", pollMs: 10, heartbeatMs: 100, handlers: { work: async () => void runs++ } }).start();
    await submit(pool, { kind: "work", leaseMs: 5000 });
    await until(async () => (await taskCounts(pool)).succeeded === 1);
    await sleep(200);
    expect(runs).toBe(1);
    await coord.stop();
    await w.stop();
  });
});
