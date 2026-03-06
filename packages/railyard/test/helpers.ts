import { applySchemas, coreSchemaSql, createPool, type Pool } from "@backbeat/core";
import { railyardSchemaSql } from "../src/index.js";

export const DATABASE_URL = process.env.TEST_DATABASE_URL ?? "";
if (!DATABASE_URL) throw new Error("set TEST_DATABASE_URL to a throwaway Postgres database (it is wiped)");

export async function freshPool(max = 30): Promise<Pool> {
  const pool = createPool(DATABASE_URL, max, "railyard-test");
  await pool.query("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  await applySchemas(pool, [coreSchemaSql(), railyardSchemaSql()]);
  return pool;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export async function until(pred: () => Promise<boolean> | boolean, timeoutMs = 20_000, everyMs = 25): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (await pred()) return;
    await sleep(everyMs);
  }
  throw new Error("condition not met in time");
}
