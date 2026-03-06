import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { NotFound, ValidationError, withTx, type Pool, type Queryable } from "@backbeat/core";

const here = dirname(fileURLToPath(import.meta.url));
export const railyardSchemaSql = (): string => readFileSync(join(here, "schema.sql"), "utf8");

/** The fencing token no longer matches: the task was reassigned (or finished) and this holder is a zombie (INV-Y3). */
export class StaleToken extends Error {
  readonly code = "STALE_TOKEN";
  constructor(readonly taskId: number, readonly token: number) {
    super(`task ${taskId}: fencing token ${token} is no longer current`);
    this.name = "StaleToken";
  }
}

export type TaskState = "pending" | "assigned" | "succeeded" | "failed";
export type Task = {
  id: number;
  kind: string;
  payload: unknown;
  state: TaskState;
  attempts: number;
  maxAttempts: number;
  leaseMs: number;
  assignedWorker: string | null;
  fenceToken: number | null;
  leaseExpiresAt: Date | null;
  result: unknown;
  lastError: string | null;
  createdAt: Date;
  finishedAt: Date | null;
};

type Row = Record<string, any>;
const toTask = (r: Row): Task => ({
  id: Number(r.id),
  kind: r.kind,
  payload: r.payload,
  state: r.state,
  attempts: r.attempts,
  maxAttempts: r.max_attempts,
  leaseMs: r.lease_ms,
  assignedWorker: r.assigned_worker,
  fenceToken: r.fence_token === null ? null : Number(r.fence_token),
  leaseExpiresAt: r.lease_expires_at,
  result: r.result,
  lastError: r.last_error,
  createdAt: r.created_at,
  finishedAt: r.finished_at,
});

// ---------------------------------------------------------------------------------------------
// Submitting and reading

export type SubmitInput = { kind: string; payload?: unknown; maxAttempts?: number; leaseMs?: number; retryDelayMs?: number; delayMs?: number; idempotencyKey?: string };

export async function submit(db: Queryable, i: SubmitInput): Promise<Task> {
  if (!i.kind) throw new ValidationError("kind is required");
  const ins = await db.query(
    `INSERT INTO ry_tasks (kind, payload, max_attempts, lease_ms, retry_delay_ms, run_at, idempotency_key)
     VALUES ($1, $2::jsonb, $3, $4, $5, now() + $6 * interval '1 millisecond', $7)
     ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`,
    [i.kind, JSON.stringify(i.payload ?? {}), i.maxAttempts ?? 3, i.leaseMs ?? 10_000, i.retryDelayMs ?? 0, i.delayMs ?? 0, i.idempotencyKey ?? null],
  );
  if (ins.rows[0]) return toTask(ins.rows[0]);
  return toTask((await db.query("SELECT * FROM ry_tasks WHERE idempotency_key = $1", [i.idempotencyKey])).rows[0] as Row);
}

export async function getTask(db: Queryable, id: number): Promise<Task> {
  const r = await db.query("SELECT * FROM ry_tasks WHERE id = $1", [id]);
  if (!r.rows[0]) throw new NotFound(`task ${id}`);
  return toTask(r.rows[0]);
}

export type AttemptRow = { attempt: number; worker: string; fenceToken: number; outcome: string; error: string | null };
export async function attemptsOf(db: Queryable, id: number): Promise<AttemptRow[]> {
  const r = await db.query("SELECT attempt, worker, fence_token, outcome, error FROM ry_attempts WHERE task_id = $1 ORDER BY attempt", [id]);
  return r.rows.map((x) => ({ attempt: x.attempt, worker: x.worker, fenceToken: Number(x.fence_token), outcome: x.outcome, error: x.error }));
}

export async function taskCounts(db: Queryable): Promise<Record<TaskState, number>> {
  const r = await db.query<{ state: TaskState; n: number }>("SELECT state, count(*)::int n FROM ry_tasks GROUP BY state");
  const out: Record<TaskState, number> = { pending: 0, assigned: 0, succeeded: 0, failed: 0 };
  for (const x of r.rows) out[x.state] = x.n;
  return out;
}

// ---------------------------------------------------------------------------------------------
// Coordinator side: assign and reap. Any number of coordinators may run.

export async function registerWorker(db: Queryable, id: string, capacity: number): Promise<void> {
  if (!id) throw new ValidationError("worker id is required");
  await db.query(
    "INSERT INTO ry_workers (id, capacity) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET capacity = EXCLUDED.capacity, last_heartbeat = now()",
    [id, capacity],
  );
}

/**
 * Hand pending, due tasks to live workers, always to the one with the most free slots (INV-Y7).
 * The advisory lock makes concurrent coordinators take turns, so free-slot counts cannot go stale.
 */
export async function assignPending(db: Pool, opts: { workerTimeoutMs: number }): Promise<number> {
  return withTx(db, async (tx) => {
    await tx.query("SELECT pg_advisory_xact_lock(2121)");
    const w = await tx.query<{ id: string; free: number }>(
      `SELECT w.id, w.capacity - count(t.id)::int AS free
         FROM ry_workers w LEFT JOIN ry_tasks t ON t.assigned_worker = w.id AND t.state = 'assigned'
        WHERE w.last_heartbeat > now() - $1 * interval '1 millisecond'
        GROUP BY w.id, w.capacity`,
      [opts.workerTimeoutMs],
    );
    const free = new Map(w.rows.filter((x) => x.free > 0).map((x) => [x.id, x.free]));
    const slots = [...free.values()].reduce((a, b) => a + b, 0);
    if (slots === 0) return 0;
    const tasks = await tx.query<{ id: string }>("SELECT id FROM ry_tasks WHERE state = 'pending' AND run_at <= now() ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED", [slots]);
    let n = 0;
    for (const t of tasks.rows) {
      let best: string | undefined;
      for (const [id, f] of [...free.entries()].sort(([a], [b]) => (a < b ? -1 : 1))) if (f > 0 && (best === undefined || f > (free.get(best) as number))) best = id;
      if (best === undefined) break;
      free.set(best, (free.get(best) as number) - 1);
      const u = await tx.query<{ fence_token: string; attempts: number }>(
        `UPDATE ry_tasks SET state = 'assigned', attempts = attempts + 1, assigned_worker = $2, fence_token = nextval('ry_fence_seq'),
                lease_expires_at = now() + lease_ms * interval '1 millisecond', updated_at = now()
          WHERE id = $1 RETURNING fence_token, attempts`,
        [t.id, best],
      );
      const row = u.rows[0] as { fence_token: string; attempts: number };
      await tx.query("INSERT INTO ry_attempts (task_id, attempt, worker, fence_token) VALUES ($1, $2, $3, $4)", [t.id, row.attempts, best, row.fence_token]);
      n++;
    }
    return n;
  });
}

/** Tasks whose lease ran out (worker dead or frozen) go back to pending, or fail when out of attempts (INV-Y5, INV-Y6). */
export async function reapExpired(db: Pool): Promise<{ requeued: number; failed: number }> {
  return withTx(db, async (tx) => {
    const exp = await tx.query<{ id: string; attempts: number; max_attempts: number; assigned_worker: string }>(
      "SELECT id, attempts, max_attempts, assigned_worker FROM ry_tasks WHERE state = 'assigned' AND lease_expires_at < now() ORDER BY id FOR UPDATE SKIP LOCKED",
    );
    let requeued = 0;
    let failed = 0;
    for (const t of exp.rows) {
      const dead = t.attempts >= t.max_attempts;
      await tx.query(
        dead
          ? `UPDATE ry_tasks SET state = 'failed', assigned_worker = NULL, lease_expires_at = NULL, last_error = $2, finished_at = now(), updated_at = now() WHERE id = $1`
          : `UPDATE ry_tasks SET state = 'pending', assigned_worker = NULL, lease_expires_at = NULL, last_error = $2,
                    run_at = now() + retry_delay_ms * interval '1 millisecond', updated_at = now() WHERE id = $1`,
        [t.id, `lease expired on worker ${t.assigned_worker}`],
      );
      await tx.query("UPDATE ry_attempts SET outcome = 'lease_expired', finished_at = now() WHERE task_id = $1 AND attempt = $2", [t.id, t.attempts]);
      if (dead) failed++;
      else requeued++;
    }
    return { requeued, failed };
  });
}

export type CoordinatorOptions = { pool: Pool; intervalMs?: number; workerTimeoutMs?: number; onError?: (e: unknown) => void };

export class Coordinator {
  private timer: NodeJS.Timeout | undefined;
  private running = false;
  private inflight: Promise<unknown> = Promise.resolve();
  constructor(private readonly o: CoordinatorOptions) {}

  async tick(): Promise<{ assigned: number; requeued: number; failed: number }> {
    const r = await reapExpired(this.o.pool);
    const assigned = await assignPending(this.o.pool, { workerTimeoutMs: this.o.workerTimeoutMs ?? 3000 });
    return { assigned, ...r };
  }

  start(): this {
    this.running = true;
    const loop = (): void => {
      if (!this.running) return;
      this.inflight = this.tick()
        .catch((e) => this.o.onError?.(e))
        .finally(() => {
          if (this.running) this.timer = setTimeout(loop, this.o.intervalMs ?? 100);
        });
    };
    loop();
    return this;
  }

  async stop(): Promise<void> {
    this.running = false;
    if (this.timer) clearTimeout(this.timer);
    await this.inflight;
  }
}

// ---------------------------------------------------------------------------------------------
// Worker side

export type Held = { taskId: number; token: number };

/** Refresh the worker's liveness and extend the leases it still holds. Returns the tokens that are still valid. */
export async function workerHeartbeat(db: Queryable, workerId: string, held: Held[]): Promise<Held[]> {
  const w = await db.query("UPDATE ry_workers SET last_heartbeat = now() WHERE id = $1", [workerId]);
  if (!w.rowCount) throw new NotFound(`worker ${workerId}`);
  if (held.length === 0) return [];
  const r = await db.query<{ id: string; fence_token: string }>(
    `UPDATE ry_tasks t SET lease_expires_at = now() + t.lease_ms * interval '1 millisecond', updated_at = now()
       FROM unnest($2::bigint[], $3::bigint[]) AS h(id, tok)
      WHERE t.id = h.id AND t.fence_token = h.tok AND t.state = 'assigned' AND t.assigned_worker = $1
      RETURNING t.id, t.fence_token`,
    [workerId, held.map((h) => h.taskId), held.map((h) => h.token)],
  );
  return r.rows.map((x) => ({ taskId: Number(x.id), token: Number(x.fence_token) }));
}

export async function assignedTo(db: Queryable, workerId: string): Promise<Task[]> {
  const r = await db.query("SELECT * FROM ry_tasks WHERE state = 'assigned' AND assigned_worker = $1 ORDER BY id", [workerId]);
  return r.rows.map(toTask);
}

/** Finish a task. Only the holder of the current token can (INV-Y3). */
export async function completeTask(db: Pool, taskId: number, token: number, result?: unknown): Promise<void> {
  await withTx(db, async (tx) => {
    const r = await tx.query(
      `UPDATE ry_tasks SET state = 'succeeded', result = $3::jsonb, assigned_worker = NULL, lease_expires_at = NULL, finished_at = now(), updated_at = now()
        WHERE id = $1 AND fence_token = $2 AND state = 'assigned' RETURNING attempts`,
      [taskId, token, JSON.stringify(result ?? null)],
    );
    if (!r.rows[0]) throw new StaleToken(taskId, token);
    await tx.query("UPDATE ry_attempts SET outcome = 'succeeded', finished_at = now() WHERE task_id = $1 AND attempt = $2", [taskId, r.rows[0].attempts]);
  });
}

/** Report a failed attempt: back to pending (after retryDelayMs) or `failed` when attempts are used up or `permanent`. */
export async function failTask(db: Pool, taskId: number, token: number, error: string, opts: { permanent?: boolean } = {}): Promise<void> {
  await withTx(db, async (tx) => {
    const cur = await tx.query<{ attempts: number; max_attempts: number }>("SELECT attempts, max_attempts FROM ry_tasks WHERE id = $1 AND fence_token = $2 AND state = 'assigned' FOR UPDATE", [taskId, token]);
    const t = cur.rows[0];
    if (!t) throw new StaleToken(taskId, token);
    const dead = opts.permanent || t.attempts >= t.max_attempts;
    await tx.query(
      dead
        ? `UPDATE ry_tasks SET state = 'failed', assigned_worker = NULL, lease_expires_at = NULL, last_error = $2, finished_at = now(), updated_at = now() WHERE id = $1`
        : `UPDATE ry_tasks SET state = 'pending', assigned_worker = NULL, lease_expires_at = NULL, last_error = $2,
                  run_at = now() + retry_delay_ms * interval '1 millisecond', updated_at = now() WHERE id = $1`,
      [taskId, error],
    );
    await tx.query("UPDATE ry_attempts SET outcome = 'failed', error = $3, finished_at = now() WHERE task_id = $1 AND attempt = $2", [taskId, t.attempts, error]);
  });
}

// ---------------------------------------------------------------------------------------------
// Fenced resource (INV-Y4): what a downstream system does with the token.

/** Accept the write only if `token` is not older than the newest token this key has seen. Returns false for a zombie. */
export async function fencedWrite(db: Queryable, key: string, token: number, value: unknown): Promise<boolean> {
  const r = await db.query(
    `INSERT INTO ry_resources (key, last_token, value) VALUES ($1, $2, $3::jsonb)
     ON CONFLICT (key) DO UPDATE SET last_token = EXCLUDED.last_token, value = EXCLUDED.value, updated_at = now()
       WHERE ry_resources.last_token <= EXCLUDED.last_token
     RETURNING key`,
    [key, token, JSON.stringify(value ?? null)],
  );
  return (r.rowCount ?? 0) > 0;
}

export async function readResource(db: Queryable, key: string): Promise<{ lastToken: number; value: unknown } | null> {
  const r = await db.query("SELECT last_token, value FROM ry_resources WHERE key = $1", [key]);
  return r.rows[0] ? { lastToken: Number(r.rows[0].last_token), value: r.rows[0].value } : null;
}

export type TaskContext = {
  task: Task;
  token: number;
  workerId: string;
  /** Aborted when a heartbeat learns the lease is gone. Long handlers should stop. */
  signal: AbortSignal;
  /** Write through the fence with this attempt's token; resolves false if a newer assignment exists. */
  fencedWrite(key: string, value: unknown): Promise<boolean>;
};
export type Handler = (ctx: TaskContext) => Promise<unknown>;

export type WorkerOptions = {
  pool: Pool;
  id: string;
  handlers: Record<string, Handler>;
  capacity?: number;
  pollMs?: number;
  /** Must be well under the shortest task lease_ms. Default 1000. */
  heartbeatMs?: number;
  onError?: (e: unknown) => void;
};

export class RailyardWorker {
  readonly id: string;
  private readonly o: WorkerOptions;
  private timers: NodeJS.Timeout[] = [];
  private running = new Map<number, { token: number; ac: AbortController; done: Promise<void> }>();
  /** Tokens finished since the current poll began. Its answer may still list them as assigned. */
  private settled = new Set<number>();
  private polling = false;
  private dead = false; // crash(): a killed process does nothing at all
  private frozen = false; // freeze(): a paused process: handlers continue, heartbeats and polling stop
  private stopping = false;
  /** Completions or writes the fence turned away (zombie evidence). */
  staleRejections = 0;
  completed = 0;

  constructor(o: WorkerOptions) {
    this.o = o;
    this.id = o.id;
  }

  get isCrashed(): boolean {
    return this.dead;
  }

  async start(): Promise<this> {
    await registerWorker(this.o.pool, this.id, this.o.capacity ?? 2);
    this.timers.push(setInterval(() => void this.beat(), this.o.heartbeatMs ?? 1000));
    this.timers.push(setInterval(() => void this.poll(), this.o.pollMs ?? 25));
    void this.poll();
    return this;
  }

  /** Simulate kill -9: timers die, in-flight handlers never report, nothing is released. */
  crash(): void {
    this.dead = true;
    this.timers.forEach(clearInterval);
    this.timers = [];
    this.running.forEach((r) => r.ac.abort());
  }

  /** Simulate a long pause (GC, VM freeze, partition): no heartbeats and no polling, but running handlers go on and may report later. */
  freeze(): void {
    this.frozen = true;
  }
  thaw(): void {
    this.frozen = false;
  }

  /** Finish what is running, take nothing new, then disconnect. */
  async stop(): Promise<void> {
    this.stopping = true;
    this.timers.forEach(clearInterval);
    this.timers = [];
    await Promise.all([...this.running.values()].map((r) => r.done));
  }

  private err(e: unknown): void {
    this.o.onError?.(e);
  }

  private async beat(): Promise<void> {
    if (this.dead || this.frozen || this.stopping && this.running.size === 0) return;
    try {
      const held = [...this.running.entries()].map(([taskId, r]) => ({ taskId, token: r.token }));
      const valid = new Set((await workerHeartbeat(this.o.pool, this.id, held)).map((h) => `${h.taskId}:${h.token}`));
      for (const h of held) if (!valid.has(`${h.taskId}:${h.token}`)) this.running.get(h.taskId)?.ac.abort(); // lease lost
    } catch (e) {
      this.err(e);
    }
  }

  private async poll(): Promise<void> {
    if (this.dead || this.frozen || this.stopping || this.polling) return;
    this.polling = true;
    // Anything finished before this point is committed, so the query below cannot return it.
    this.settled.clear();
    try {
      const mine = await assignedTo(this.o.pool, this.id);
      for (const t of mine) {
        const cur = this.running.get(t.id);
        if (cur && cur.token === t.fenceToken) continue;
        if (this.settled.has(t.fenceToken as number)) continue; // finished while this answer was on its way
        if (cur) cur.ac.abort(); // same task, newer token: the old attempt is a zombie of ours
        this.launch(t);
      }
    } catch (e) {
      this.err(e);
    } finally {
      this.polling = false;
    }
  }

  private launch(task: Task): void {
    const token = task.fenceToken as number;
    const ac = new AbortController();
    const entry = { token, ac, done: Promise.resolve() };
    const h = this.o.handlers[task.kind];
    const ctx: TaskContext = {
      task,
      token,
      workerId: this.id,
      signal: ac.signal,
      fencedWrite: async (key, value) => {
        if (this.dead) throw new Error("worker crashed");
        const ok = await fencedWrite(this.o.pool, key, token, value);
        if (!ok) this.staleRejections++;
        return ok;
      },
    };
    entry.done = (async () => {
      try {
        if (!h) throw new Error(`no handler for kind ${task.kind}`);
        const result = await h(ctx);
        if (this.dead) return; // a killed process reports nothing
        await completeTask(this.o.pool, task.id, token, result);
        this.completed++;
      } catch (e) {
        if (this.dead) return;
        if (e instanceof StaleToken) {
          this.staleRejections++;
          return;
        }
        try {
          await failTask(this.o.pool, task.id, token, e instanceof Error ? e.message : String(e));
        } catch (e2) {
          if (e2 instanceof StaleToken) this.staleRejections++;
          else this.err(e2);
        }
      } finally {
        this.settled.add(token);
        if (this.running.get(task.id) === entry) this.running.delete(task.id);
      }
    })();
    this.running.set(task.id, entry);
  }
}
