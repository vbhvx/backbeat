import { applySchemas, coreSchemaSql, createPool, type Pool } from "../src/index.js";

export const DATABASE_URL = process.env.TEST_DATABASE_URL ?? ""; // never DATABASE_URL: tests wipe the database
if (!DATABASE_URL) throw new Error("set TEST_DATABASE_URL to a throwaway Postgres database (it is wiped)");

export async function freshPool(max = 20, extra: string[] = []): Promise<Pool> {
  const pool = createPool(DATABASE_URL, max, "backbeat-test");
  await pool.query("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  await applySchemas(pool, [coreSchemaSql(), ...extra]);
  return pool;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function until(pred: () => Promise<boolean>, timeoutMs = 20_000, everyMs = 50): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (await pred()) return;
    await sleep(everyMs);
  }
  throw new Error("condition not met in time");
}

/** Force a running job's lease to be already expired (instead of waiting for the clock). */
export async function expireLease(pool: Pool, id: string): Promise<void> {
  await pool.query("UPDATE bb_jobs SET lease_expires_at = now() - interval '1 second' WHERE id = $1 AND state = 'running'", [id]);
}
