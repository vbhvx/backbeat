import { afterAll, beforeEach, describe, expect, it } from "vitest";
import type { Pool } from "@backbeat/core";
import { attemptsOf, Coordinator, fencedWrite, getTask, RailyardWorker, readResource, submit } from "../src/index.js";
import { freshPool, sleep, until } from "./helpers.js";

let pool: Pool;
beforeEach(async () => {
  pool?.end().catch(() => undefined);
  pool = await freshPool();
});
afterAll(async () => pool?.end());

describe("fenced resource (INV-Y4)", () => {
  it("accepts equal or newer tokens, rejects older ones", async () => {
    expect(await fencedWrite(pool, "k", 5, "a")).toBe(true);
    expect(await fencedWrite(pool, "k", 5, "a2")).toBe(true); // same holder may write again
    expect(await fencedWrite(pool, "k", 9, "b")).toBe(true);
    expect(await fencedWrite(pool, "k", 7, "zombie")).toBe(false);
    expect(await readResource(pool, "k")).toMatchObject({ lastToken: 9, value: "b" });
  });
  it("property-ish: any interleaving of writers leaves the value of the highest token", async () => {
    const tokens = [3, 10, 1, 7, 10, 2, 8, 5, 9, 4, 6, 10];
    await Promise.all(tokens.map((t) => fencedWrite(pool, "k", t, `v${t}`)));
    expect((await readResource(pool, "k"))?.lastToken).toBe(10);
    expect((await readResource(pool, "k"))?.value).toBe("v10");
  });
});

describe("zombie worker", () => {
  it("a frozen worker whose task moved on can neither write nor complete when it wakes up", async () => {
    const coord = new Coordinator({ pool, intervalMs: 20, workerTimeoutMs: 400 });
    const events: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const slow = new RailyardWorker({
      pool,
      id: "slow",
      capacity: 1,
      pollMs: 10,
      heartbeatMs: 80,
      handlers: {
        job: async (ctx) => {
          events.push(`slow start t${ctx.token}`);
          expect(await ctx.fencedWrite("out", { by: "slow-early" })).toBe(true); // fine: it is the holder now
          await gate; // the process is paused here...
          const ok = await ctx.fencedWrite("out", { by: "slow-late" }); // ...and wakes up later
          events.push(`slow late write accepted=${ok}`);
          return { by: "slow" };
        },
      },
    });
    await slow.start();
    const t = await submit(pool, { kind: "job", leaseMs: 300, maxAttempts: 3 });
    coord.start();
    await until(() => events.length > 0);
    slow.freeze(); // stops heartbeating while the handler is stuck
    const fast = new RailyardWorker({
      pool,
      id: "fast",
      capacity: 1,
      pollMs: 10,
      heartbeatMs: 80,
      handlers: { job: async (ctx) => (await ctx.fencedWrite("out", { by: "fast" }), { by: "fast" }) },
    });
    await fast.start();
    await until(async () => (await getTask(pool, t.id)).state === "succeeded");
    const winner = await getTask(pool, t.id);
    expect(winner.result).toEqual({ by: "fast" });
    const mid = await readResource(pool, "out");
    expect(mid?.value).toEqual({ by: "fast" });

    // the zombie wakes up: its write and its completion are both turned away
    slow.thaw();
    release();
    await until(() => events.some((e) => e.startsWith("slow late write")));
    await sleep(100);
    expect(events).toContain("slow late write accepted=false");
    expect(slow.staleRejections).toBeGreaterThanOrEqual(2); // the write and the completion
    const after = await getTask(pool, t.id);
    expect(after.result).toEqual({ by: "fast" });
    expect(await readResource(pool, "out")).toMatchObject({ value: { by: "fast" }, lastToken: after.fenceToken });
    const att = await attemptsOf(pool, t.id);
    expect(att.map((a) => a.outcome)).toEqual(["lease_expired", "succeeded"]);
    expect(att[1]?.worker).toBe("fast");
    expect((att[1]?.fenceToken as number) > (att[0]?.fenceToken as number)).toBe(true);
    await coord.stop();
    await Promise.all([slow.stop(), fast.stop()]);
  });

  it("a worker that learns its lease is gone aborts the handler's signal", async () => {
    const coord = new Coordinator({ pool, intervalMs: 20, workerTimeoutMs: 400 }).start();
    let aborted = false;
    const w = new RailyardWorker({
      pool,
      id: "w",
      capacity: 1,
      pollMs: 10,
      heartbeatMs: 60,
      handlers: {
        job: async (ctx) => {
          await new Promise<void>((r) => ctx.signal.addEventListener("abort", () => ((aborted = true), r())));
          return null;
        },
      },
    });
    await w.start();
    const t = await submit(pool, { kind: "job", leaseMs: 5000 });
    await until(async () => (await getTask(pool, t.id)).state === "assigned");
    await sleep(100);
    await pool.query("UPDATE ry_tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1", [t.id]);
    await until(() => aborted);
    await coord.stop();
    w.crash();
  });
});
