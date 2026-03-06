import { applySchemas, coreSchemaSql, createPool, type Pool } from "@backbeat/core";
import { riffSchemaSql } from "../src/index.js";

export const DATABASE_URL = process.env.TEST_DATABASE_URL ?? "";
if (!DATABASE_URL) throw new Error("set TEST_DATABASE_URL to a throwaway Postgres database (it is wiped)");

export async function freshPool(max = 20): Promise<Pool> {
  const pool = createPool(DATABASE_URL, max, "riff-test");
  await pool.query("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  await applySchemas(pool, [coreSchemaSql(), riffSchemaSql()]);
  return pool;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
