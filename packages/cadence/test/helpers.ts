import { applySchemas, coreSchemaSql, createPool, silentLogger, Worker, type Pool } from "@backbeat/core";
import { cadenceSchemaSql, STEP_QUEUE, type Cadence } from "../src/index.js";

export const DATABASE_URL = process.env.TEST_DATABASE_URL ?? "";
if (!DATABASE_URL) throw new Error("set TEST_DATABASE_URL to a throwaway Postgres database (it is wiped)");

export async function freshPool(max = 30): Promise<Pool> {
  const pool = createPool(DATABASE_URL, max, "cadence-test");
  await pool.query("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  await applySchemas(pool, [coreSchemaSql(), cadenceSchemaSql()]);
  await pool.query("CREATE TABLE trace (run_id text, step text, ev text, at timestamptz DEFAULT clock_timestamp())");
  return pool;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export async function until(pred: () => Promise<boolean>, timeoutMs = 30_000): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (await pred()) return;
    await sleep(50);
  }
  throw new Error("condition not met in time");
}

export function cadenceWorker(pool: Pool, cad: Cadence, extra: { reaper?: boolean } = {}): Worker {
  return new Worker({ pool, queues: { [STEP_QUEUE]: cad.queue }, tasks: [cad.task], pollMs: 20, reapIntervalMs: 100, scheduler: false, log: silentLogger, ...extra }).start();
}

export const fast = { kind: "fixed" as const, baseMs: 20, capMs: 20, jitter: "none" as const };
