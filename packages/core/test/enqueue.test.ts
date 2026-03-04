import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { enqueue, enqueueMany, getJob, withTx, type Pool } from "../src/index.js";
import { freshPool } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool();
});
afterAll(async () => {
  await pool.end();
});

describe("enqueue", () => {
  it("creates an available job with defaults", async () => {
    const j = await enqueue(pool, { queue: "q1", kind: "email", payload: { to: "a@example.test" } });
    expect(j.created).toBe(true);
    expect(j.state).toBe("available");
    expect(j.attempts).toBe(0);
    expect(j.maxAttempts).toBe(5);
    expect(j.payload).toEqual({ to: "a@example.test" });
  });

  it("honours delayMs and runAt", async () => {
    const now = Date.now();
    const d = await enqueue(pool, { queue: "q1", kind: "k", delayMs: 60_000 });
    expect(d.runAt.getTime()).toBeGreaterThan(now + 55_000);
    const at = new Date(now + 3_600_000);
    const a = await enqueue(pool, { queue: "q1", kind: "k", runAt: at, delayMs: 5 });
    expect(a.runAt.getTime()).toBe(at.getTime());
  });

  it("INV-6: 50 parallel enqueues with one idempotency key create one job and all return its id", async () => {
    const results = await Promise.all(
      Array.from({ length: 50 }, () => enqueue(pool, { queue: "q-idem", kind: "charge", payload: { n: 1 }, idempotencyKey: "order-42" })),
    );
    const ids = new Set(results.map((r) => r.id));
    expect(ids.size).toBe(1);
    expect(results.filter((r) => r.created).length).toBe(1);
    const n = await pool.query("SELECT count(*)::int AS n FROM bb_jobs WHERE queue = 'q-idem'");
    expect(n.rows[0].n).toBe(1);
  });

  it("INV-6: the same key on another queue is a different job", async () => {
    const a = await enqueue(pool, { queue: "q-a", kind: "k", idempotencyKey: "same" });
    const b = await enqueue(pool, { queue: "q-b", kind: "k", idempotencyKey: "same" });
    expect(a.id).not.toBe(b.id);
  });

  it("INV-14 basis: a job enqueued inside a rolled-back transaction does not exist", async () => {
    let id = "";
    await expect(
      withTx(pool, async (tx) => {
        id = (await enqueue(tx, { queue: "q-tx", kind: "k" })).id;
        throw new Error("boom");
      }),
    ).rejects.toThrow("boom");
    expect(await getJob(pool, id)).toBeNull();
  });

  it("validates input", async () => {
    await expect(enqueue(pool, { queue: "Bad Queue", kind: "k" })).rejects.toThrow(/queue/);
    await expect(enqueue(pool, { queue: "q", kind: "" })).rejects.toThrow(/kind/);
    await expect(enqueue(pool, { queue: "q", kind: "k", maxAttempts: 0 })).rejects.toThrow(/maxAttempts/);
  });

  it("enqueueMany inserts in one statement", async () => {
    const ids = await enqueueMany(pool, Array.from({ length: 500 }, (_, i) => ({ queue: "q-many", kind: "k", payload: { i } })));
    expect(ids.length).toBe(500);
    const n = await pool.query("SELECT count(*)::int AS n FROM bb_jobs WHERE queue = 'q-many'");
    expect(n.rows[0].n).toBe(500);
  });
});
