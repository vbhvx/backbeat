import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import type pg from "pg";

const here = dirname(fileURLToPath(import.meta.url));

/** The SQL for the core (jobs) schema. */
export const coreSchemaSql = (): string => readFileSync(join(here, "schema.sql"), "utf8");

/**
 * Apply schema scripts in order under an advisory lock, so many processes can start at once.
 * Every script is idempotent, but re-running DDL (triggers, functions) takes ACCESS EXCLUSIVE
 * locks that deadlock with live workers. So each script's hash is recorded, and a script that
 * was already applied is skipped: a worker joining a running fleet executes no DDL at all.
 */
export async function applySchemas(pool: pg.Pool, sqls: string[]): Promise<void> {
  const c = await pool.connect();
  try {
    await c.query("SELECT pg_advisory_lock(1515)");
    await c.query("CREATE TABLE IF NOT EXISTS bb_migrations (hash text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())");
    for (const sql of sqls) {
      const hash = createHash("sha256").update(sql).digest("hex");
      if ((await c.query("SELECT 1 FROM bb_migrations WHERE hash = $1", [hash])).rows[0]) continue;
      await c.query("BEGIN");
      try {
        await c.query(sql);
        await c.query("INSERT INTO bb_migrations (hash) VALUES ($1)", [hash]);
        await c.query("COMMIT");
      } catch (e) {
        await c.query("ROLLBACK").catch(() => undefined);
        throw e;
      }
    }
  } finally {
    await c.query("SELECT pg_advisory_unlock(1515)").catch(() => undefined);
    c.release();
  }
}
