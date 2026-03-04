import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  DEFAULT_BACKOFF,
  enqueue,
  InvalidState,
  NotFound,
  parseBackoff,
  PermanentError,
  ValidationError,
  withTx,
  type BackoffPolicy,
  type JobState,
  type Pool,
  type PoolClient,
  type Queryable,
  type QueueConfig,
} from "@backbeat/core";
import { newSecret, signedHeaders } from "./signature.js";

const here = dirname(fileURLToPath(import.meta.url));
export const knockSchemaSql = (): string => readFileSync(join(here, "schema.sql"), "utf8");
export const inboxSchemaSql = (): string => readFileSync(join(here, "inbox.sql"), "utf8");

export const DELIVER_QUEUE = "knock.deliver";
const id = (prefix: string) => `${prefix}_${randomBytes(12).toString("base64url")}`;

// ---------------------------------------------------------------------------------------------
// Endpoints

export type Endpoint = {
  id: string;
  url: string;
  eventTypes: string[];
  enabled: boolean;
  maxAttempts: number;
  timeoutMs: number;
  backoff: BackoffPolicy;
  description: string | null;
  createdAt: Date;
};

export type EndpointInput = {
  url: string;
  eventTypes?: string[];
  secret?: string;
  maxAttempts?: number;
  timeoutMs?: number;
  backoff?: Partial<BackoffPolicy>;
  description?: string;
  /** Allow loopback, private and link-local hosts. Default true (the demo receiver is local). */
  allowPrivate?: boolean;
};

const PRIVATE_HOST = /^(localhost|127\.\d+\.\d+\.\d+|10\.\d+\.\d+\.\d+|172\.(1[6-9]|2\d|3[01])\.\d+\.\d+|192\.168\.\d+\.\d+|169\.254\.\d+\.\d+|0\.0\.0\.0|\[?::1\]?|\[?f[cd][0-9a-f]{2}:.*)$/i;

export function validateEndpointUrl(raw: string, allowPrivate = true): URL {
  let u: URL;
  try {
    u = new URL(raw);
  } catch {
    throw new ValidationError("url is not a valid URL");
  }
  if (u.protocol !== "http:" && u.protocol !== "https:") throw new ValidationError("url must be http or https");
  if (u.username || u.password) throw new ValidationError("url must not contain credentials");
  if (!allowPrivate && PRIVATE_HOST.test(u.hostname)) throw new ValidationError("url points at a private or loopback address");
  return u;
}

const toEndpoint = (r: Record<string, any>): Endpoint => ({
  id: r.id,
  url: r.url,
  eventTypes: r.event_types,
  enabled: r.enabled,
  maxAttempts: r.max_attempts,
  timeoutMs: r.timeout_ms,
  backoff: parseBackoff(r.backoff),
  description: r.description,
  createdAt: r.created_at,
});

/** Register an endpoint. The secret is returned here and never again by the list APIs. */
export async function createEndpoint(db: Queryable, input: EndpointInput): Promise<Endpoint & { secret: string }> {
  validateEndpointUrl(input.url, input.allowPrivate ?? true);
  const secret = input.secret ?? newSecret();
  if (secret.length < 32) throw new ValidationError("secret must be at least 32 characters");
  const types = input.eventTypes?.length ? input.eventTypes : ["*"];
  for (const t of types) if (t !== "*" && !/^[a-z0-9_.-]{1,100}\*?$/.test(t)) throw new ValidationError(`bad event type filter "${t}"`);
  const r = await db.query(
    `INSERT INTO knock_endpoints (id, url, secret, event_types, max_attempts, timeout_ms, backoff, description)
     VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8) RETURNING *`,
    [id("ep"), input.url, secret, types, input.maxAttempts ?? 8, input.timeoutMs ?? 10_000, JSON.stringify({ ...DEFAULT_BACKOFF, baseMs: 5000, capMs: 3_600_000, ...(input.backoff ?? {}) }), input.description ?? null],
  );
  return { ...toEndpoint(r.rows[0]), secret };
}

export async function listEndpoints(db: Queryable): Promise<Endpoint[]> {
  const r = await db.query("SELECT * FROM knock_endpoints ORDER BY created_at");
  return r.rows.map(toEndpoint);
}

export async function setEndpointEnabled(db: Queryable, endpointId: string, enabled: boolean): Promise<void> {
  const r = await db.query("UPDATE knock_endpoints SET enabled = $2 WHERE id = $1", [endpointId, enabled]);
  if (r.rowCount === 0) throw new NotFound(`endpoint ${endpointId}`);
}

// ---------------------------------------------------------------------------------------------
// Events (the transactional outbox)

export type KnockEvent = { id: string; type: string; body: string; createdAt: Date };
export type EmitInput = { type: string; data: unknown; id?: string };

/** Does an endpoint filter match an event type? "*" matches all; "payment.*" matches a prefix. */
export function typeMatches(filters: string[], type: string): boolean {
  return filters.some((f) => f === "*" || f === type || (f.endsWith("*") && type.startsWith(f.slice(0, -1))));
}

/**
 * Record an event and one delivery (with its delivery job) per matching enabled endpoint, using the
 * caller's transaction client (INV-14): commit and every delivery will happen; roll back and none
 * will. Passing your own `id` makes emission idempotent: the same id returns the original event.
 */
export async function emit(tx: PoolClient | Pool, input: EmitInput): Promise<KnockEvent & { deliveries: string[]; created: boolean }> {
  if (!/^[a-z0-9_.-]{1,100}$/.test(input.type)) throw new ValidationError("type must match [a-z0-9_.-]{1,100}");
  const eventId = input.id ?? id("evt");
  if (!/^[A-Za-z0-9_-]{1,100}$/.test(eventId)) throw new ValidationError("event id must match [A-Za-z0-9_-]{1,100}");
  const run = async (c: PoolClient | Pool) => {
    const createdAt = (await c.query<{ now: Date }>("SELECT now() AS now")).rows[0]!.now;
    // The body is fixed here, once, and sent byte-for-byte on every attempt (INV-12).
    const body = JSON.stringify({ id: eventId, type: input.type, created_at: createdAt.toISOString(), data: input.data ?? null });
    const ins = await c.query("INSERT INTO knock_events (id, type, body, created_at) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING RETURNING *", [eventId, input.type, body, createdAt]);
    if (!ins.rows[0]) {
      const ev = (await c.query("SELECT * FROM knock_events WHERE id = $1", [eventId])).rows[0];
      const ds = await c.query("SELECT id FROM knock_deliveries WHERE event_id = $1 ORDER BY id", [eventId]);
      return { id: ev.id, type: ev.type, body: ev.body, createdAt: ev.created_at, deliveries: ds.rows.map((d) => d.id as string), created: false };
    }
    const eps = await c.query("SELECT * FROM knock_endpoints WHERE enabled");
    const deliveries: string[] = [];
    for (const row of eps.rows) {
      const ep = toEndpoint(row);
      if (!typeMatches(ep.eventTypes, input.type)) continue;
      const deliveryId = id("dlv");
      const job = await enqueue(c, {
        queue: DELIVER_QUEUE,
        kind: input.type,
        payload: { deliveryId },
        maxAttempts: ep.maxAttempts,
        backoff: ep.backoff,
        visibilityMs: ep.timeoutMs + 15_000,
        idempotencyKey: deliveryId,
      });
      await c.query("INSERT INTO knock_deliveries (id, event_id, endpoint_id, job_id) VALUES ($1, $2, $3, $4)", [deliveryId, eventId, ep.id, job.id]);
      deliveries.push(deliveryId);
    }
    return { id: eventId, type: input.type, body, createdAt, deliveries, created: true };
  };
  // A bare pool gets its own transaction so the event and its deliveries are still atomic.
  if (typeof (tx as Pool).connect === "function" && !("release" in tx)) return withTx(tx as Pool, run);
  return run(tx);
}

// ---------------------------------------------------------------------------------------------
// Delivery (the knock.deliver queue handler)

export type DeliverOptions = {
  fetch?: typeof fetch;
  concurrency?: number;
  /** Max response bytes kept per attempt for debugging. */
  keepResponseBytes?: number;
};

/**
 * The handler for `knock.deliver` jobs. Signs the stored body with a fresh timestamp, POSTs it with
 * the endpoint's timeout, records the attempt, and treats only 2xx as success. Everything else
 * throws, so Backbeat retries with the endpoint's backoff and dead-letters at its limit.
 */
export function deliveryQueue(pool: Pool, opts: DeliverOptions = {}): QueueConfig {
  const doFetch = opts.fetch ?? fetch;
  const keep = opts.keepResponseBytes ?? 512;
  return {
    concurrency: opts.concurrency ?? 16,
    timeoutMs: 120_000,
    handler: async (job, ctx) => {
      const { deliveryId } = job.payload as { deliveryId: string };
      const r = await pool.query(
        `SELECT d.id, d.event_id, e.body, ep.url, ep.secret, ep.enabled, ep.timeout_ms
           FROM knock_deliveries d JOIN knock_events e ON e.id = d.event_id JOIN knock_endpoints ep ON ep.id = d.endpoint_id
          WHERE d.id = $1`,
        [deliveryId],
      );
      const d = r.rows[0];
      if (!d) throw new PermanentError(`delivery ${deliveryId} not found`);
      if (!d.enabled) throw new Error("endpoint disabled; will retry until re-enabled or out of attempts");
      const t = Math.floor(Date.now() / 1000);
      const started = performance.now();
      let status: number | null = null;
      let error: string | null = null;
      let response: string | null = null;
      try {
        const res = await doFetch(d.url, {
          method: "POST",
          body: d.body,
          headers: signedHeaders(d.secret, d.event_id, d.body, t, job.attempts),
          redirect: "manual",
          signal: AbortSignal.any([ctx.signal, AbortSignal.timeout(d.timeout_ms)]),
        });
        status = res.status;
        response = (await res.text()).slice(0, keep);
      } catch (e) {
        const err = e as Error;
        error = err.name === "TimeoutError" ? `timeout after ${d.timeout_ms} ms` : `${err.name}: ${err.message}${(err as { cause?: Error }).cause ? ` (${(err as { cause?: Error }).cause!.message})` : ""}`;
      }
      const duration = Math.round(performance.now() - started);
      await pool.query(
        `INSERT INTO knock_attempts (delivery_id, job_id, job_attempt, status_code, duration_ms, error, response, signature_ts)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
        [deliveryId, job.id, job.attempts, status, duration, error, response, t],
      );
      if (status !== null && status >= 200 && status < 300) return { status, durationMs: duration };
      throw new Error(error ?? `receiver answered HTTP ${status}`);
    },
  };
}

// ---------------------------------------------------------------------------------------------
// Replay (INV-16: new attempts, same event id and body; history untouched)

async function replayLocked(c: PoolClient, deliveryId: string): Promise<{ deliveryId: string; jobId: string }> {
  const r = await c.query(
    `SELECT d.id, d.replays, d.endpoint_id, d.event_id, e.type, j.state, ep.max_attempts, ep.backoff, ep.timeout_ms
       FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id JOIN knock_endpoints ep ON ep.id = d.endpoint_id
       JOIN knock_events e ON e.id = d.event_id
      WHERE d.id = $1 FOR UPDATE OF d`,
    [deliveryId],
  );
  const d = r.rows[0];
  if (!d) throw new NotFound(`delivery ${deliveryId}`);
  if (d.state === "available" || d.state === "running") throw new InvalidState(`delivery ${deliveryId} is still in flight; replay it after it finishes`);
  const n = d.replays + 1;
  const job = await enqueue(c, {
    queue: DELIVER_QUEUE,
    kind: d.type,
    payload: { deliveryId, replay: n },
    maxAttempts: d.max_attempts,
    backoff: parseBackoff(d.backoff),
    visibilityMs: d.timeout_ms + 15_000,
    idempotencyKey: `${deliveryId}:replay:${n}`,
  });
  await c.query("UPDATE knock_deliveries SET job_id = $2, replays = $3 WHERE id = $1", [deliveryId, job.id, n]);
  return { deliveryId, jobId: job.id };
}

export async function replayDelivery(pool: Pool, deliveryId: string): Promise<{ deliveryId: string; jobId: string }> {
  return withTx(pool, (c) => replayLocked(c, deliveryId));
}

/** Replay every finished delivery of an event (in-flight ones are skipped and reported). */
export async function replayEvent(pool: Pool, eventId: string): Promise<{ replayed: string[]; skipped: string[] }> {
  return withTx(pool, async (c) => {
    const ds = await c.query("SELECT id FROM knock_deliveries WHERE event_id = $1 ORDER BY id", [eventId]);
    if (ds.rows.length === 0 && !(await c.query("SELECT 1 FROM knock_events WHERE id = $1", [eventId])).rows[0]) throw new NotFound(`event ${eventId}`);
    const replayed: string[] = [];
    const skipped: string[] = [];
    for (const { id: did } of ds.rows) {
      try {
        await replayLocked(c, did);
        replayed.push(did);
      } catch (e) {
        if (e instanceof InvalidState) skipped.push(did);
        else throw e;
      }
    }
    return { replayed, skipped };
  });
}

/** Replay every dead delivery for an endpoint (after the receiver is fixed). */
export async function replayDead(pool: Pool, endpointId: string): Promise<number> {
  const r = await pool.query(
    `SELECT d.id FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id WHERE d.endpoint_id = $1 AND j.state = 'dead' ORDER BY d.created_at`,
    [endpointId],
  );
  for (const row of r.rows) await replayDelivery(pool, row.id);
  return r.rows.length;
}

// ---------------------------------------------------------------------------------------------
// Queries. A delivery's state is its current job's state (one source of truth).

export type DeliveryState = "pending" | "delivering" | "retrying" | "delivered" | "dead" | "cancelled";

export function deliveryState(job: { state: JobState; attempts: number }): DeliveryState {
  switch (job.state) {
    case "available":
      return job.attempts === 0 ? "pending" : "retrying";
    case "running":
      return "delivering";
    case "succeeded":
      return "delivered";
    case "dead":
      return "dead";
    case "cancelled":
      return "cancelled";
  }
}

export type Delivery = {
  id: string;
  eventId: string;
  eventType: string;
  endpointId: string;
  endpointUrl: string;
  jobId: string;
  state: DeliveryState;
  attempts: number;
  maxAttempts: number;
  nextAttemptAt: Date | null;
  lastError: string | null;
  replays: number;
  createdAt: Date;
};

const DELIVERY_SELECT = `
  SELECT d.id, d.event_id, e.type AS event_type, d.endpoint_id, ep.url AS endpoint_url, d.job_id::text, d.replays, d.created_at,
         j.state, j.attempts, j.max_attempts, j.run_at, j.last_error
    FROM knock_deliveries d JOIN knock_events e ON e.id = d.event_id
    JOIN knock_endpoints ep ON ep.id = d.endpoint_id JOIN bb_jobs j ON j.id = d.job_id`;

const toDelivery = (r: Record<string, any>): Delivery => ({
  id: r.id,
  eventId: r.event_id,
  eventType: r.event_type,
  endpointId: r.endpoint_id,
  endpointUrl: r.endpoint_url,
  jobId: r.job_id,
  state: deliveryState(r as { state: JobState; attempts: number }),
  attempts: r.attempts,
  maxAttempts: r.max_attempts,
  nextAttemptAt: r.state === "available" ? r.run_at : null,
  lastError: r.last_error,
  replays: r.replays,
  createdAt: r.created_at,
});

const STATE_SQL: Record<DeliveryState, string> = {
  pending: "j.state = 'available' AND j.attempts = 0",
  retrying: "j.state = 'available' AND j.attempts > 0",
  delivering: "j.state = 'running'",
  delivered: "j.state = 'succeeded'",
  dead: "j.state = 'dead'",
  cancelled: "j.state = 'cancelled'",
};

export async function listDeliveries(db: Queryable, f: { state?: DeliveryState; endpointId?: string; eventId?: string; limit?: number } = {}): Promise<Delivery[]> {
  const where: string[] = [];
  const args: unknown[] = [];
  if (f.state) where.push(STATE_SQL[f.state]);
  if (f.endpointId) where.push(`d.endpoint_id = $${args.push(f.endpointId)}`);
  if (f.eventId) where.push(`d.event_id = $${args.push(f.eventId)}`);
  const limit = `$${args.push(Math.min(Math.max(f.limit ?? 50, 1), 500))}`;
  const r = await db.query(`${DELIVERY_SELECT} ${where.length ? "WHERE " + where.join(" AND ") : ""} ORDER BY d.created_at DESC, d.id LIMIT ${limit}`, args);
  return r.rows.map(toDelivery);
}

export type DeliveryAttempt = { jobId: string; jobAttempt: number; statusCode: number | null; durationMs: number; error: string | null; response: string | null; signatureTs: number; createdAt: Date };

export async function getDelivery(db: Queryable, deliveryId: string): Promise<(Delivery & { attemptLog: DeliveryAttempt[] }) | null> {
  const r = await db.query(`${DELIVERY_SELECT} WHERE d.id = $1`, [deliveryId]);
  if (!r.rows[0]) return null;
  const a = await db.query("SELECT * FROM knock_attempts WHERE delivery_id = $1 ORDER BY id", [deliveryId]);
  return {
    ...toDelivery(r.rows[0]),
    attemptLog: a.rows.map((x) => ({
      jobId: String(x.job_id),
      jobAttempt: x.job_attempt,
      statusCode: x.status_code,
      durationMs: x.duration_ms,
      error: x.error,
      response: x.response,
      signatureTs: Number(x.signature_ts),
      createdAt: x.created_at,
    })),
  };
}

export async function getEvent(db: Queryable, eventId: string): Promise<(KnockEvent & { deliveries: Delivery[] }) | null> {
  const r = await db.query("SELECT * FROM knock_events WHERE id = $1", [eventId]);
  if (!r.rows[0]) return null;
  return { id: r.rows[0].id, type: r.rows[0].type, body: r.rows[0].body, createdAt: r.rows[0].created_at, deliveries: await listDeliveries(db, { eventId, limit: 500 }) };
}

export async function listEvents(db: Queryable, limit = 50): Promise<KnockEvent[]> {
  const r = await db.query("SELECT * FROM knock_events ORDER BY created_at DESC, id LIMIT $1", [Math.min(Math.max(limit, 1), 500)]);
  return r.rows.map((x) => ({ id: x.id, type: x.type, body: x.body, createdAt: x.created_at }));
}

export async function deliveryStats(db: Queryable): Promise<Record<DeliveryState, number>> {
  const r = await db.query(`SELECT j.state, (j.attempts > 0) AS tried, count(*)::int AS n FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id GROUP BY 1, 2`);
  const out: Record<DeliveryState, number> = { pending: 0, delivering: 0, retrying: 0, delivered: 0, dead: 0, cancelled: 0 };
  for (const row of r.rows) out[deliveryState({ state: row.state, attempts: row.tried ? 1 : 0 })] += row.n;
  return out;
}

// ---------------------------------------------------------------------------------------------
// Receiver kit: the idempotent consumer (INV-15)

export type Dedupe = {
  /**
   * Run `effect` at most once per event id. The inbox row and the effect commit in one
   * transaction: if the effect throws, neither is kept and a redelivery will try again.
   */
  process<T>(eventId: string, effect: (tx: PoolClient) => Promise<T>): Promise<{ duplicate: true } | { duplicate: false; result: T }>;
};

export function createDedupe(pool: Pool, consumer = "default"): Dedupe {
  return {
    process: (eventId, effect) =>
      withTx(pool, async (tx) => {
        // A concurrent duplicate blocks here on the primary key until the first commits or rolls back.
        const r = await tx.query("INSERT INTO knock_inbox (consumer, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING", [consumer, eventId]);
        if (r.rowCount === 0) return { duplicate: true as const };
        return { duplicate: false as const, result: await effect(tx) };
      }),
  };
}
