import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { applySchemas, claim, coreSchemaSql, enqueue, isConnectionError, withTx, type Pool } from "../src/index.js";
import { freshPool, sleep } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool();
});
afterAll(async () => {
  await pool.end();
});

describe("regressions found by the failure drills", () => {
  it("re-applying the schema while a worker holds row locks does not block (no DDL is re-run)", async () => {
    await enqueue(pool, { queue: "mig", kind: "k" });
    const c = await pool.connect();
    await c.query("BEGIN");
    await claim(c, { queues: ["mig"], workerId: "busy" }); // holds a row lock on bb_jobs, uncommitted
    const t0 = Date.now();
    await Promise.race([applySchemas(pool, [coreSchemaSql()]), sleep(3000).then(() => Promise.reject(new Error("migration blocked by a live worker")))]);
    expect(Date.now() - t0).toBeLessThan(1000);
    await c.query("ROLLBACK");
    c.release();
  });

  it("a connection killed mid-transaction surfaces as an error to the caller, not a process crash, and the pool recovers", async () => {
    const victim = withTx(pool, async (tx) => {
      const pid = (await tx.query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
      await pool.query("SELECT pg_terminate_backend($1)", [pid]); // the server goes away under us
      await sleep(100); // the client emits 'error' while checked out and idle between queries
      await tx.query("SELECT 1");
    });
    const err = await victim.then(
      () => null,
      (e) => e,
    );
    expect(err).not.toBeNull();
    expect(isConnectionError(err)).toBe(true);
    // The broken client was discarded: the pool keeps working.
    for (let i = 0; i < 25; i++) expect((await pool.query("SELECT 1 AS ok")).rows[0].ok).toBe(1);
  });
});
