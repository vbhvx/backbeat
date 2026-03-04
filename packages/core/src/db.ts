import pg from "pg";

export type Pool = pg.Pool;
export type PoolClient = pg.PoolClient;
/** Anything that can run a query: a pool, or a client inside the caller's transaction. */
export type Queryable = Pick<pg.Pool, "query"> | pg.PoolClient;

/**
 * A pool that survives Postgres restarts. pg emits "error" on a client whose server went away,
 * both when it is idle in the pool and when it is checked out between two queries of a
 * transaction. Without a listener that is an uncaught exception that kills the process (found by
 * `npm run drill:pg-restart`). The pending or next query on that client fails, the caller sees that
 * error, and the broken client is discarded on release.
 */
export function createPool(connectionString: string, max = 10, name = "backbeat"): pg.Pool {
  const pool = new pg.Pool({ connectionString, max, application_name: name, connectionTimeoutMillis: 5_000 });
  pool.on("error", () => undefined);
  pool.on("connect", (client) => {
    client.on("error", () => undefined);
  });
  return pool;
}

/** Run fn inside BEGIN/COMMIT on one pooled client. Rolls back on any error. */
export async function withTx<T>(pool: pg.Pool, fn: (c: pg.PoolClient) => Promise<T>): Promise<T> {
  const c = await pool.connect();
  let broken: Error | undefined;
  try {
    await c.query("BEGIN");
    const out = await fn(c);
    await c.query("COMMIT");
    return out;
  } catch (e) {
    if (isConnectionError(e)) broken = e as Error;
    await c.query("ROLLBACK").catch(() => undefined);
    throw e;
  } finally {
    c.release(broken); // a client whose connection broke is destroyed, not returned to the pool
  }
}

/** True for errors that mean "the database is unreachable or restarting" rather than a bad query. */
export function isConnectionError(e: unknown): boolean {
  const err = e as { code?: string; message?: string };
  if (!err) return false;
  if (err.code && /^(08|57P0)/.test(err.code)) return true; // connection exception, admin/crash shutdown
  if (err.code === "ECONNREFUSED" || err.code === "ENOENT" || err.code === "ECONNRESET" || err.code === "EPIPE") return true;
  return /Connection terminated|connection timeout|Client has encountered a connection error|not queryable|terminating connection/i.test(err.message ?? "");
}
