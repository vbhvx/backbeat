import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { claim, complete, enqueue, type Pool } from "../src/index.js";
import { freshPool } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool();
});
afterAll(async () => {
  await pool.end();
});

const STATES = ["available", "running", "succeeded", "dead", "cancelled"] as const;
const LEGAL = new Set(["available>running", "available>cancelled", "running>succeeded", "running>available", "running>dead", "dead>available", "dead>cancelled"]);

/** Put a fresh job into `state` through raw SQL, bypassing the trigger (it is disabled for setup). */
async function jobIn(state: (typeof STATES)[number]): Promise<string> {
  const j = await enqueue(pool, { queue: "sm", kind: "k" });
  await pool.query("ALTER TABLE bb_jobs DISABLE TRIGGER bb_jobs_transition");
  try {
    await pool.query(
      `UPDATE bb_jobs SET state = $2, attempts = 1,
              lease_token = CASE WHEN $2 = 'running' THEN gen_random_uuid() END,
              lease_expires_at = CASE WHEN $2 = 'running' THEN now() + interval '1 minute' END
        WHERE id = $1`,
      [j.id, state],
    );
  } finally {
    await pool.query("ALTER TABLE bb_jobs ENABLE TRIGGER bb_jobs_transition");
  }
  return j.id;
}

describe("INV-8 state machine (database trigger)", () => {
  for (const from of STATES)
    for (const to of STATES) {
      if (from === to) continue;
      const legal = LEGAL.has(`${from}>${to}`);
      it(`${from} -> ${to} is ${legal ? "allowed" : "rejected"}`, async () => {
        const id = await jobIn(from);
        const q = pool.query(
          `UPDATE bb_jobs SET state = $2,
                  lease_token = CASE WHEN $2 = 'running' THEN gen_random_uuid() END,
                  lease_expires_at = CASE WHEN $2 = 'running' THEN now() + interval '1 minute' END,
                  attempts = CASE WHEN $2 = 'running' THEN attempts + 1 ELSE attempts END,
                  max_attempts = 10
            WHERE id = $1`,
          [id, to],
        );
        if (legal) await expect(q).resolves.toBeTruthy();
        else await expect(q).rejects.toThrow(/illegal transition|terminal/);
      });
    }

  it("terminal rows cannot be edited at all", async () => {
    const j = await enqueue(pool, { queue: "sm2", kind: "k" });
    const [c] = await claim(pool, { queues: ["sm2"], workerId: "w" });
    await complete(pool, c!, { ok: 1 });
    await expect(pool.query("UPDATE bb_jobs SET result = '{\"ok\":2}' WHERE id = $1", [j.id])).rejects.toThrow(/terminal/);
  });

  it("attempts never decrease, and never exceed max_attempts", async () => {
    const id = await jobIn("dead");
    await expect(pool.query("UPDATE bb_jobs SET attempts = 0 WHERE id = $1", [id])).rejects.toThrow(/may not decrease/);
    await expect(pool.query("UPDATE bb_jobs SET attempts = 99 WHERE id = $1", [id])).rejects.toThrow(/attempts_le_max/);
  });

  it("a running job must hold a lease, and only a running job may", async () => {
    const id = await jobIn("available");
    await expect(pool.query("UPDATE bb_jobs SET lease_token = gen_random_uuid(), lease_expires_at = now() WHERE id = $1", [id])).rejects.toThrow(/lease_iff_running/);
  });
});
