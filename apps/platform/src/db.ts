import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { cadenceSchemaSql } from "@backbeat/cadence";
import { applySchemas, coreSchemaSql, type Pool } from "@backbeat/core";
import { inboxSchemaSql, knockSchemaSql } from "@backbeat/knock";

const here = dirname(fileURLToPath(import.meta.url));
const platformSql = () => readFileSync(join(here, "platform.sql"), "utf8");

/** Apply every schema (idempotent, serialised by an advisory lock). */
export async function migrate(pool: Pool): Promise<void> {
  await applySchemas(pool, [coreSchemaSql(), knockSchemaSql(), inboxSchemaSql(), cadenceSchemaSql(), platformSql()]);
}

/** Drop everything and recreate (tests, drills and benchmarks only). */
export async function resetDatabase(pool: Pool): Promise<void> {
  await pool.query("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  await migrate(pool);
}
