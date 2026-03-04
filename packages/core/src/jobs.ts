import { backoffDelay, DEFAULT_BACKOFF, parseBackoff, type BackoffPolicy } from "./backoff.js";
import { isConnectionError, type Pool, type PoolClient, type Queryable } from "./db.js";
import { InvalidState, LeaseLost, NotFound, ValidationError } from "./errors.js";

export type JobState = "available" | "running" | "succeeded" | "dead" | "cancelled";
export const JOB_STATES: readonly JobState[] = ["available", "running", "succeeded", "dead", "cancelled"];

export type Job = {
  id: string; // bigint as string
  queue: string;
  kind: string;
  payload: unknown;
  priority: number;
  state: JobState;
  runAt: Date;
  attempts: number;
  maxAttempts: number;
  backoff: BackoffPolicy;
  visibilityMs: number;
  leaseToken: string | null;
  leaseOwner: string | null;
  leaseExpiresAt: Date | null;
  idempotencyKey: string | null;
  result: unknown;
  lastError: string | null;
  createdAt: Date;
  updatedAt: Date;
  startedAt: Date | null;
  finishedAt: Date | null;
};

/** A job as handed to a worker by claim(): it always carries the lease token that fences it. */
export type ClaimedJob = Job & { leaseToken: string; leaseExpiresAt: Date };

export type EnqueueInput = {
  queue: string;
  kind: string;
  payload?: unknown;
  priority?: number;
  /** Absolute time to run at. Wins over delayMs. */
  runAt?: Date;
  delayMs?: number;
  maxAttempts?: number;
  backoff?: Partial<BackoffPolicy>;
  /** How long a claim is valid without a heartbeat. */
  visibilityMs?: number;
  /** At most one job per (queue, idempotencyKey) ever exists (INV-6). */
  idempotencyKey?: string;
};

const QUEUE_RE = /^[a-z0-9][a-z0-9._-]{0,62}$/;

type Row = {
  id: string;
  queue: string;
  kind: string;
  payload: unknown;
  priority: number;
  state: JobState;
  run_at: Date;
  attempts: number;
  max_attempts: number;
  backoff: unknown;
  visibility_ms: number;
  lease_token: string | null;
  lease_owner: string | null;
  lease_expires_at: Date | null;
  idempotency_key: string | null;
  result: unknown;
  last_error: string | null;
  created_at: Date;
  updated_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
};

export function toJob(r: Row): Job {
  return {
    id: String(r.id),
    queue: r.queue,
    kind: r.kind,
    payload: r.payload,
    priority: r.priority,
    state: r.state,
    runAt: r.run_at,
    attempts: r.attempts,
    maxAttempts: r.max_attempts,
    backoff: parseBackoff(r.backoff),
    visibilityMs: r.visibility_ms,
    leaseToken: r.lease_token,
    leaseOwner: r.lease_owner,
    leaseExpiresAt: r.lease_expires_at,
    idempotencyKey: r.idempotency_key,
    result: r.result,
    lastError: r.last_error,
    createdAt: r.created_at,
    updatedAt: r.updated_at,
    startedAt: r.started_at,
    finishedAt: r.finished_at,
  };
}

function validate(input: EnqueueInput): void {
  if (!QUEUE_RE.test(input.queue)) throw new ValidationError(`invalid queue name "${input.queue}"`);
  if (!input.kind || input.kind.length > 128) throw new ValidationError("kind must be 1-128 characters");
  if (input.maxAttempts !== undefined && (!Number.isInteger(input.maxAttempts) || input.maxAttempts < 1 || input.maxAttempts > 100))
    throw new ValidationError("maxAttempts must be an integer 1-100");
  if (input.visibilityMs !== undefined && (!Number.isInteger(input.visibilityMs) || input.visibilityMs < 100))
    throw new ValidationError("visibilityMs must be an integer >= 100");
  if (input.idempotencyKey !== undefined && (input.idempotencyKey.length < 1 || input.idempotencyKey.length > 255))
    throw new ValidationError("idempotencyKey must be 1-255 characters");
}

const INSERT_COLS = "queue, kind, payload, priority, run_at, max_attempts, attempt_budget, backoff, visibility_ms, idempotency_key";

function params(input: EnqueueInput): unknown[] {
  const maxAttempts = input.maxAttempts ?? 5;
  return [
    input.queue,
    input.kind,
    JSON.stringify(input.payload ?? {}),
    input.priority ?? 0,
    input.runAt ?? null,
    Math.max(0, Math.round(input.delayMs ?? 0)),
    maxAttempts,
    JSON.stringify({ ...DEFAULT_BACKOFF, ...(input.backoff ?? {}) }),
    input.visibilityMs ?? 30_000,
    input.idempotencyKey ?? null,
  ];
}

/**
 * Insert a job. Pass a transaction client to make the job part of your own transaction (the outbox
 * pattern: the job exists if and only if your transaction commits).
 * Returns `created: false` and the existing job when the idempotency key was already used.
 */
export async function enqueue(db: Queryable, input: EnqueueInput): Promise<Job & { created: boolean }> {
  validate(input);
  const ins = await db.query<Row>(
    `INSERT INTO bb_jobs (${INSERT_COLS})
     VALUES ($1, $2, $3::jsonb, $4, COALESCE($5::timestamptz, now() + $6::int * interval '1 millisecond'), $7, $7, $8::jsonb, $9, $10)
     ON CONFLICT ON CONSTRAINT bb_jobs_idem DO NOTHING
     RETURNING *`,
    params(input),
  );
  if (ins.rows[0]) return { ...toJob(ins.rows[0]), created: true };
  const existing = await db.query<Row>("SELECT * FROM bb_jobs WHERE queue = $1 AND idempotency_key = $2", [input.queue, input.idempotencyKey]);
  if (!existing.rows[0]) throw new Error("idempotent enqueue conflict but no existing row (concurrent rollback); retry");
  return { ...toJob(existing.rows[0]), created: false };
}

/** Insert many jobs in one statement (no idempotency keys). Returns their ids in order. */
export async function enqueueMany(db: Queryable, inputs: EnqueueInput[]): Promise<string[]> {
  if (inputs.length === 0) return [];
  for (const i of inputs) {
    validate(i);
    if (i.idempotencyKey !== undefined) throw new ValidationError("enqueueMany does not take idempotency keys; use enqueue");
  }
  const cols = inputs.map(params);
  const col = (k: number) => cols.map((c) => c[k]);
  const r = await db.query<{ id: string }>(
    `INSERT INTO bb_jobs (${INSERT_COLS})
     SELECT q, k, p::jsonb, pr, COALESCE(ra, now() + d * interval '1 millisecond'), m, m, b::jsonb, v, NULL
       FROM unnest($1::text[], $2::text[], $3::text[], $4::int[], $5::timestamptz[], $6::int[], $7::int[], $8::text[], $9::int[])
         AS t(q, k, p, pr, ra, d, m, b, v)
     RETURNING id`,
    [col(0), col(1), col(2), col(3), col(4), col(5), col(6), col(7), col(8)],
  );
  return r.rows.map((x) => String(x.id));
}

export type ClaimOptions = { queues: string[]; workerId: string; limit?: number };

/**
 * Claim up to `limit` due jobs (INV-1). One statement: lock candidates with FOR UPDATE SKIP LOCKED,
 * mark them running with a fresh lease token, count the attempt, and open an attempt row.
 * Concurrent claimers skip each other's rows instead of waiting, so no job is handed out twice.
 */
export async function claim(db: Queryable, opts: ClaimOptions): Promise<ClaimedJob[]> {
  const limit = opts.limit ?? 1;
  if (limit < 1 || opts.queues.length === 0) return [];
  const r = await db.query<Row>(
    `WITH c AS (
       SELECT j.id FROM bb_jobs j
        WHERE j.state = 'available' AND j.run_at <= now() AND j.queue = ANY($1::text[])
          AND NOT EXISTS (SELECT 1 FROM bb_queues q WHERE q.name = j.queue AND q.paused)
        ORDER BY j.priority DESC, j.run_at, j.id
        LIMIT $2
        FOR UPDATE SKIP LOCKED
     ), u AS (
       UPDATE bb_jobs j
          SET state = 'running', attempts = j.attempts + 1, lease_token = gen_random_uuid(), lease_owner = $3,
              lease_expires_at = now() + j.visibility_ms * interval '1 millisecond',
              started_at = now(), updated_at = now()
         FROM c WHERE j.id = c.id
       RETURNING j.*
     ), a AS (
       INSERT INTO bb_attempts (job_id, attempt, worker, lease_token)
       SELECT id, attempts, lease_owner, lease_token FROM u
     )
     SELECT * FROM u ORDER BY priority DESC, run_at, id`,
    [opts.queues, limit, opts.workerId],
  );
  return r.rows.map((row) => toJob(row) as ClaimedJob);
}

type Lease = { id: string; leaseToken: string };

/** Extend the lease by the job's visibility timeout. Throws LeaseLost if the token is stale (INV-2). */
export async function heartbeat(db: Queryable, job: Lease): Promise<Date> {
  const r = await db.query<{ lease_expires_at: Date }>(
    `UPDATE bb_jobs SET lease_expires_at = now() + visibility_ms * interval '1 millisecond', updated_at = now()
      WHERE id = $1 AND lease_token = $2 AND state = 'running'
      RETURNING lease_expires_at`,
    [job.id, job.leaseToken],
  );
  if (!r.rows[0]) throw new LeaseLost(job.id);
  return r.rows[0].lease_expires_at;
}

/** Run inside the completion transaction, after the fenced update succeeded. */
export type SuccessHook = (tx: PoolClient, job: ClaimedJob, result: unknown) => Promise<void>;

const COMPLETE_SQL = `
  WITH u AS (
    UPDATE bb_jobs SET state = 'succeeded', result = $3::jsonb, lease_token = NULL, lease_owner = NULL,
           lease_expires_at = NULL, finished_at = now(), updated_at = now()
     WHERE id = $1 AND lease_token = $2 AND state = 'running'
    RETURNING id, attempts
  ), a AS (
    UPDATE bb_attempts t SET outcome = 'succeeded', finished_at = now() FROM u
     WHERE t.job_id = u.id AND t.attempt = u.attempts
  )
  SELECT id FROM u`;

/**
 * Mark the job succeeded, fenced by its lease token (INV-2). With a hook, the update and the hook
 * share one transaction: either both commit or neither does, and a stale worker's hook never runs.
 */
export async function complete(pool: Pool, job: ClaimedJob, result?: unknown, hook?: SuccessHook): Promise<void> {
  const resultJson = result === undefined ? null : JSON.stringify(result);
  if (!hook) {
    const r = await pool.query(COMPLETE_SQL, [job.id, job.leaseToken, resultJson]);
    if (r.rowCount === 0) throw new LeaseLost(job.id);
    return;
  }
  const c = await pool.connect();
  let broken: Error | undefined;
  try {
    await c.query("BEGIN");
    const r = await c.query(COMPLETE_SQL, [job.id, job.leaseToken, resultJson]);
    if (r.rowCount === 0) throw new LeaseLost(job.id);
    await hook(c, job, result);
    await c.query("COMMIT");
  } catch (e) {
    await c.query("ROLLBACK").catch(() => undefined);
    broken = isConnectionError(e) ? (e as Error) : undefined;
    throw e;
  } finally {
    c.release(broken);
  }
}

export type FailOutcome = { state: "available" | "dead"; runAt: Date; delayMs: number };

/**
 * Record a failed attempt, fenced by the lease token. Retries after backoffDelay(attempts) (INV-4),
 * or dead-letters when the attempts are used up or `permanent` is set (INV-5).
 */
export async function fail(db: Queryable, job: ClaimedJob, error: string, opts: { permanent?: boolean; rng?: () => number } = {}): Promise<FailOutcome> {
  const delayMs = backoffDelay(job.backoff, job.attempts, opts.rng);
  const msg = error.slice(0, 4000);
  const r = await db.query<{ state: "available" | "dead"; run_at: Date }>(
    `WITH u AS (
       UPDATE bb_jobs SET
              state = CASE WHEN $5 OR attempts >= max_attempts THEN 'dead' ELSE 'available' END,
              run_at = CASE WHEN $5 OR attempts >= max_attempts THEN run_at ELSE now() + $3::int * interval '1 millisecond' END,
              finished_at = CASE WHEN $5 OR attempts >= max_attempts THEN now() ELSE NULL END,
              last_error = $4, lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
        WHERE id = $1 AND lease_token = $2 AND state = 'running'
       RETURNING id, attempts, state, run_at
     ), a AS (
       UPDATE bb_attempts t SET outcome = 'failed', error = $4, finished_at = now() FROM u
        WHERE t.job_id = u.id AND t.attempt = u.attempts
     )
     SELECT state, run_at FROM u`,
    [job.id, job.leaseToken, delayMs, msg, opts.permanent === true],
  );
  const row = r.rows[0];
  if (!row) throw new LeaseLost(job.id);
  return { state: row.state, runAt: row.run_at, delayMs: row.state === "dead" ? 0 : delayMs };
}

/**
 * Return expired leases to the queue (with backoff) or dead-letter them (INV-3, INV-5). The crashed
 * attempt counts: attempts was incremented at claim time. Safe to run from many processes at once.
 */
export async function reapExpired(pool: Pool, opts: { limit?: number; rng?: () => number } = {}): Promise<{ retried: number; dead: number; ids: string[] }> {
  const c = await pool.connect();
  let broken: Error | undefined;
  try {
    await c.query("BEGIN");
    const r = await c.query<Row>(
      `SELECT * FROM bb_jobs WHERE state = 'running' AND lease_expires_at < now()
        ORDER BY lease_expires_at LIMIT $1 FOR UPDATE SKIP LOCKED`,
      [opts.limit ?? 500],
    );
    if (r.rows.length === 0) {
      await c.query("COMMIT");
      return { retried: 0, dead: 0, ids: [] };
    }
    const jobs = r.rows.map(toJob);
    const ids = jobs.map((j) => j.id);
    const delays = jobs.map((j) => backoffDelay(j.backoff, j.attempts, opts.rng));
    const u = await c.query<{ id: string; state: string; attempts: number }>(
      `UPDATE bb_jobs j SET
              state = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'available' END,
              run_at = CASE WHEN j.attempts >= j.max_attempts THEN j.run_at ELSE now() + d.delay * interval '1 millisecond' END,
              finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() ELSE NULL END,
              last_error = 'lease expired (worker crashed, hung or lost its connection)',
              lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
         FROM unnest($1::bigint[], $2::int[]) AS d(id, delay)
        WHERE j.id = d.id
       RETURNING j.id, j.state, j.attempts`,
      [ids, delays],
    );
    await c.query(
      `UPDATE bb_attempts t SET outcome = 'lease_expired', error = 'lease expired', finished_at = now()
         FROM unnest($1::bigint[], $2::int[]) AS d(id, attempt)
        WHERE t.job_id = d.id AND t.attempt = d.attempt AND t.outcome = 'running'`,
      [u.rows.map((x) => x.id), u.rows.map((x) => x.attempts)],
    );
    await c.query("COMMIT");
    const dead = u.rows.filter((x) => x.state === "dead").length;
    return { retried: u.rows.length - dead, dead, ids };
  } catch (e) {
    await c.query("ROLLBACK").catch(() => undefined);
    broken = isConnectionError(e) ? (e as Error) : undefined;
    throw e;
  } finally {
    c.release(broken);
  }
}

/** Operator action: give a dead job a fresh attempt budget and make it claimable now. */
export async function requeue(db: Queryable, id: string): Promise<Job> {
  const r = await db.query<Row>(
    `UPDATE bb_jobs SET state = 'available', run_at = now(), max_attempts = attempts + attempt_budget,
            finished_at = NULL, updated_at = now()
      WHERE id = $1 AND state = 'dead' RETURNING *`,
    [id],
  );
  if (r.rows[0]) return toJob(r.rows[0]);
  await getJobOrThrow(db, id);
  throw new InvalidState(`job ${id} is not dead; only dead jobs can be requeued`);
}

/** Requeue every dead job in a queue. Returns how many were requeued. */
export async function requeueDead(db: Queryable, queue: string): Promise<number> {
  const r = await db.query(
    `UPDATE bb_jobs SET state = 'available', run_at = now(), max_attempts = attempts + attempt_budget, finished_at = NULL, updated_at = now()
      WHERE queue = $1 AND state = 'dead'`,
    [queue],
  );
  return r.rowCount ?? 0;
}

/** Operator action: cancel a job that is waiting or dead. Running jobs cannot be cancelled (their worker owns them). */
export async function cancel(db: Queryable, id: string): Promise<Job> {
  const r = await db.query<Row>(
    `UPDATE bb_jobs SET state = 'cancelled', finished_at = now(), updated_at = now()
      WHERE id = $1 AND state IN ('available', 'dead') RETURNING *`,
    [id],
  );
  if (r.rows[0]) return toJob(r.rows[0]);
  const j = await getJobOrThrow(db, id);
  throw new InvalidState(`job ${id} is ${j.state}; only available or dead jobs can be cancelled`);
}

export async function getJob(db: Queryable, id: string): Promise<Job | null> {
  if (!/^\d{1,18}$/.test(id)) return null;
  const r = await db.query<Row>("SELECT * FROM bb_jobs WHERE id = $1", [id]);
  return r.rows[0] ? toJob(r.rows[0]) : null;
}

async function getJobOrThrow(db: Queryable, id: string): Promise<Job> {
  const j = await getJob(db, id);
  if (!j) throw new NotFound(`job ${id}`);
  return j;
}

export type Attempt = {
  attempt: number;
  worker: string;
  leaseToken: string;
  outcome: "running" | "succeeded" | "failed" | "lease_expired" | "lease_lost";
  error: string | null;
  startedAt: Date;
  finishedAt: Date | null;
};

export async function listAttempts(db: Queryable, jobId: string): Promise<Attempt[]> {
  const r = await db.query(
    `SELECT attempt, worker, lease_token, outcome, error, started_at, finished_at FROM bb_attempts WHERE job_id = $1 ORDER BY attempt`,
    [jobId],
  );
  return r.rows.map((x) => ({
    attempt: x.attempt,
    worker: x.worker,
    leaseToken: x.lease_token,
    outcome: x.outcome,
    error: x.error,
    startedAt: x.started_at,
    finishedAt: x.finished_at,
  }));
}

export type ListJobsFilter = { queue?: string; state?: JobState; kind?: string; limit?: number; beforeId?: string };

/** Newest first, keyset-paginated by id. */
export async function listJobs(db: Queryable, f: ListJobsFilter = {}): Promise<Job[]> {
  const where: string[] = [];
  const args: unknown[] = [];
  const add = (sql: string, v: unknown) => {
    args.push(v);
    where.push(sql.replace("?", `$${args.length}`));
  };
  if (f.queue) add("queue = ?", f.queue);
  if (f.state) add("state = ?", f.state);
  if (f.kind) add("kind = ?", f.kind);
  if (f.beforeId) add("id < ?", f.beforeId);
  args.push(Math.min(Math.max(f.limit ?? 50, 1), 500));
  const r = await db.query<Row>(
    `SELECT * FROM bb_jobs ${where.length ? "WHERE " + where.join(" AND ") : ""} ORDER BY id DESC LIMIT $${args.length}`,
    args,
  );
  return r.rows.map(toJob);
}

export async function setQueuePaused(db: Queryable, queue: string, paused: boolean): Promise<void> {
  if (!QUEUE_RE.test(queue)) throw new ValidationError(`invalid queue name "${queue}"`);
  await db.query(
    `INSERT INTO bb_queues (name, paused) VALUES ($1, $2)
     ON CONFLICT (name) DO UPDATE SET paused = EXCLUDED.paused, updated_at = now()`,
    [queue, paused],
  );
}

export type QueueStats = {
  queue: string;
  paused: boolean;
  counts: Record<JobState, number>;
  /** Due jobs waiting to be claimed. */
  due: number;
  /** Age in ms of the oldest due available job (0 if none): the queue's lag. */
  oldestDueMs: number;
  succeededLastMinute: number;
};

export async function queueStats(db: Queryable): Promise<QueueStats[]> {
  const r = await db.query<{ queue: string; state: JobState; n: string }>("SELECT queue, state, count(*) AS n FROM bb_jobs GROUP BY queue, state");
  const lag = await db.query<{ queue: string; due: string; oldest_ms: string | null; done_1m: string }>(
    `SELECT queue,
            count(*) FILTER (WHERE state = 'available' AND run_at <= now()) AS due,
            (extract(epoch FROM now() - min(run_at) FILTER (WHERE state = 'available' AND run_at <= now())) * 1000)::bigint AS oldest_ms,
            count(*) FILTER (WHERE state = 'succeeded' AND finished_at > now() - interval '1 minute') AS done_1m
       FROM bb_jobs WHERE state IN ('available', 'succeeded') GROUP BY queue`,
  );
  const q = await db.query<{ name: string; paused: boolean }>("SELECT name, paused FROM bb_queues");
  const out = new Map<string, QueueStats>();
  const get = (name: string): QueueStats => {
    let s = out.get(name);
    if (!s) {
      s = { queue: name, paused: false, counts: { available: 0, running: 0, succeeded: 0, dead: 0, cancelled: 0 }, due: 0, oldestDueMs: 0, succeededLastMinute: 0 };
      out.set(name, s);
    }
    return s;
  };
  for (const row of q.rows) get(row.name).paused = row.paused;
  for (const row of r.rows) get(row.queue).counts[row.state] = Number(row.n);
  for (const row of lag.rows) {
    const s = get(row.queue);
    s.due = Number(row.due);
    s.oldestDueMs = Number(row.oldest_ms ?? 0);
    s.succeededLastMinute = Number(row.done_1m);
  }
  return [...out.values()].sort((a, b) => a.queue.localeCompare(b.queue));
}

/**
 * Delete finished (succeeded or cancelled) jobs older than `olderThanMs`. Queues named in
 * `excludeQueues` are kept, because Knock deliveries and Cadence steps reference their jobs.
 */
export async function prune(db: Queryable, olderThanMs: number, excludeQueues: string[] = ["knock.deliver", "cadence.step"]): Promise<number> {
  const r = await db.query(
    `DELETE FROM bb_jobs WHERE state IN ('succeeded', 'cancelled') AND finished_at < now() - $1::bigint * interval '1 millisecond'
        AND NOT (queue = ANY($2::text[]))`,
    [olderThanMs, excludeQueues],
  );
  return r.rowCount ?? 0;
}
