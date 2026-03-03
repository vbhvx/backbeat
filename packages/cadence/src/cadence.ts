import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import {
  enqueue,
  InvalidState,
  NotFound,
  PermanentError,
  ValidationError,
  withTx,
  type BackoffPolicy,
  type JobState,
  type Logger,
  type PeriodicTask,
  type Pool,
  type PoolClient,
  type Queryable,
  type QueueConfig,
} from "@backbeat/core";
import { sinks, validateGraph } from "./graph.js";

const here = dirname(fileURLToPath(import.meta.url));
export const cadenceSchemaSql = (): string => readFileSync(join(here, "schema.sql"), "utf8");
export const STEP_QUEUE = "cadence.step";

export type StepContext<I = unknown> = {
  input: I;
  /** Outputs of this step's dependencies, by step name, exactly as stored. */
  deps: Record<string, unknown>;
  runId: string;
  step: string;
  attempt: number;
  /** `<runId>:<step>`: stable across re-executions. Use it for side effects (INV-20 is at-least-once per step). */
  idempotencyKey: string;
  signal: AbortSignal;
  log: Logger;
};

export type StepDef<I = unknown> = {
  deps?: string[];
  run: (ctx: StepContext<I>) => Promise<unknown>;
  maxAttempts?: number;
  backoff?: Partial<BackoffPolicy>;
  /** Lease length without a heartbeat (the worker heartbeats automatically). */
  visibilityMs?: number;
};

export type WorkflowDef<I = unknown> = { name: string; description?: string; steps: Record<string, StepDef<I>> };
export type Workflow<I = unknown> = WorkflowDef<I> & { order: string[]; graph: Record<string, string[]>; sinks: string[] };

/** Validate a workflow definition (INV-17). Throws GraphError for cycles, unknown or self dependencies. */
export function defineWorkflow<I = unknown>(def: WorkflowDef<I>): Workflow<I> {
  if (!/^[a-z][a-z0-9_.-]{0,62}$/.test(def.name)) throw new ValidationError(`bad workflow name "${def.name}"`);
  const graph = Object.fromEntries(Object.entries(def.steps).map(([k, v]) => [k, [...(v.deps ?? [])]]));
  const order = validateGraph(graph);
  return { ...def, graph, order, sinks: sinks(graph) };
}

export type RunState = "running" | "succeeded" | "failed" | "cancelled";
export type StepView = {
  step: string;
  deps: string[];
  /** pending (waiting for deps) | queued | running | retrying | succeeded | dead | cancelled */
  state: "pending" | "queued" | "running" | "retrying" | "succeeded" | "dead" | "cancelled";
  jobId: string | null;
  attempts: number;
  executions: number;
  output: unknown;
  lastError: string | null;
  finishedAt: Date | null;
};
export type Run = {
  id: string;
  workflow: string;
  input: unknown;
  state: RunState;
  output: unknown;
  error: string | null;
  createdAt: Date;
  finishedAt: Date | null;
};

const newId = () => `run_${randomBytes(10).toString("base64url")}`;

export type Cadence = {
  workflows: Map<string, Workflow<any>>;
  /** Queue config for `cadence.step`; register it on a Worker. */
  queue: QueueConfig;
  /** Periodic reconciler task; register it on a Worker (any number may run). */
  task: PeriodicTask;
  /** Start a run. Pass a transaction client to start it atomically with your own writes. */
  start(workflow: string, input?: unknown, opts?: { idempotencyKey?: string; tx?: PoolClient }): Promise<Run & { created: boolean }>;
  retryRun(runId: string): Promise<Run>;
  cancelRun(runId: string): Promise<Run>;
  reconcile(): Promise<{ failed: number; revived: number; repaired: number }>;
};

async function enqueueStep(c: Queryable, wf: Workflow<any>, runId: string, step: string): Promise<void> {
  const def = wf.steps[step]!;
  const job = await enqueue(c, {
    queue: STEP_QUEUE,
    kind: `${wf.name}/${step}`,
    payload: { runId, step },
    maxAttempts: def.maxAttempts ?? 3,
    ...(def.backoff ? { backoff: def.backoff } : {}),
    visibilityMs: def.visibilityMs ?? 30_000,
    idempotencyKey: `${runId}:${step}`,
  });
  await c.query("UPDATE cadence_steps SET state = 'queued', job_id = $3 WHERE run_id = $1 AND step = $2 AND state = 'pending'", [runId, step, job.id]);
}

const toRun = (r: Record<string, any>): Run => ({
  id: r.id,
  workflow: r.workflow,
  input: r.input,
  state: r.state,
  output: r.output,
  error: r.error,
  createdAt: r.created_at,
  finishedAt: r.finished_at,
});

export function createCadence(pool: Pool, workflows: Array<Workflow<any>>, opts: { concurrency?: number; reconcileEveryMs?: number } = {}): Cadence {
  const registry = new Map(workflows.map((w) => [w.name, w]));
  const wfOf = (name: string): Workflow<any> => {
    const wf = registry.get(name);
    if (!wf) throw new NotFound(`workflow ${name}`);
    return wf;
  };

  const start: Cadence["start"] = async (workflow, input = null, o = {}) => {
    const wf = wfOf(workflow);
    const run = async (c: PoolClient) => {
      const id = newId();
      const ins = await c.query(
        `INSERT INTO cadence_runs (id, workflow, input, graph, idempotency_key) VALUES ($1, $2, $3::jsonb, $4::jsonb, $5)
         ON CONFLICT (workflow, idempotency_key) DO NOTHING RETURNING *`,
        [id, wf.name, JSON.stringify(input), JSON.stringify(wf.graph), o.idempotencyKey ?? null],
      );
      if (!ins.rows[0]) {
        const ex = await c.query("SELECT * FROM cadence_runs WHERE workflow = $1 AND idempotency_key = $2", [wf.name, o.idempotencyKey]);
        return { ...toRun(ex.rows[0]), created: false };
      }
      await c.query(
        `INSERT INTO cadence_steps (run_id, step, deps) SELECT $1, s, string_to_array(d, ',') FROM unnest($2::text[], $3::text[]) AS t(s, d)`,
        [id, wf.order, wf.order.map((s) => wf.graph[s]!.join(","))],
      );
      // string_to_array('', ',') is '{}', so roots get empty deps.
      for (const s of wf.order) if (wf.graph[s]!.length === 0) await enqueueStep(c, wf, id, s);
      return { ...toRun(ins.rows[0]), created: true };
    };
    return o.tx ? run(o.tx) : withTx(pool, run);
  };

  /** INV-19: runs inside the step job's completion transaction, after the fenced job update. */
  const onSuccess = async (tx: PoolClient, job: { payload: unknown; id: string }, result: unknown) => {
    const { runId, step } = job.payload as { runId: string; step: string };
    // Serialise completions within one run, so two parallel steps finishing at the same moment
    // cannot both miss that their shared dependent became ready.
    const run = (await tx.query("SELECT workflow, state FROM cadence_runs WHERE id = $1 FOR UPDATE", [runId])).rows[0];
    if (!run) return;
    // 'dead' is accepted too: an operator may requeue a dead step's job and it may finish before
    // the reconciler has marked the step queued again.
    const done = await tx.query(
      `UPDATE cadence_steps SET state = 'succeeded', output = $3::jsonb, finished_at = now()
        WHERE run_id = $1 AND step = $2 AND state IN ('queued', 'dead') AND job_id = $4`,
      [runId, step, JSON.stringify(result ?? null), job.id],
    );
    if (done.rowCount === 0) return;
    if (run.state === "failed") {
      const dead = await tx.query("SELECT 1 FROM cadence_steps WHERE run_id = $1 AND state = 'dead' LIMIT 1", [runId]);
      if (dead.rows[0]) return;
      await tx.query("UPDATE cadence_runs SET state = 'running', error = NULL, finished_at = NULL WHERE id = $1", [runId]);
    } else if (run.state !== "running") return;
    const wf = registry.get(run.workflow);
    const ready = await tx.query(
      `SELECT s.step FROM cadence_steps s
        WHERE s.run_id = $1 AND s.state = 'pending' AND $2 = ANY(s.deps)
          AND NOT EXISTS (SELECT 1 FROM cadence_steps d WHERE d.run_id = s.run_id AND d.step = ANY(s.deps) AND d.state <> 'succeeded')`,
      [runId, step],
    );
    for (const r of ready.rows) if (wf) await enqueueStep(tx, wf, runId, r.step);
    await finishIfDone(tx, runId);
  };

  const finishIfDone = async (tx: Queryable, runId: string) => {
    const left = await tx.query("SELECT count(*)::int AS n FROM cadence_steps WHERE run_id = $1 AND state <> 'succeeded'", [runId]);
    if (left.rows[0].n > 0) return;
    const graph = (await tx.query("SELECT graph FROM cadence_runs WHERE id = $1", [runId])).rows[0].graph as Record<string, string[]>;
    const outs = await tx.query("SELECT step, output FROM cadence_steps WHERE run_id = $1 AND step = ANY($2::text[])", [runId, sinks(graph)]);
    const output = Object.fromEntries(outs.rows.map((r) => [r.step, r.output]));
    await tx.query("UPDATE cadence_runs SET state = 'succeeded', output = $2::jsonb, finished_at = now() WHERE id = $1 AND state = 'running'", [runId, JSON.stringify(output)]);
  };

  const queue: QueueConfig = {
    concurrency: opts.concurrency ?? 8,
    timeoutMs: 10 * 60_000,
    onSuccess,
    handler: async (job, ctx) => {
      const { runId, step } = job.payload as { runId: string; step: string };
      const r = await pool.query("SELECT workflow, input, state FROM cadence_runs WHERE id = $1", [runId]);
      const run = r.rows[0];
      if (!run) throw new PermanentError(`run ${runId} not found`);
      if (run.state === "cancelled") throw new PermanentError(`run ${runId} was cancelled`);
      const wf = registry.get(run.workflow);
      const def = wf?.steps[step];
      if (!wf || !def) throw new PermanentError(`no definition for ${run.workflow}/${step} in this worker`);
      const deps = await pool.query("SELECT step, output FROM cadence_steps WHERE run_id = $1 AND step = ANY($2::text[]) AND state = 'succeeded'", [runId, wf.graph[step]]);
      if (deps.rows.length !== wf.graph[step]!.length) throw new Error(`dependencies of ${step} are not all complete`); // cannot happen (INV-18); retried if it does
      await pool.query("UPDATE cadence_steps SET executions = executions + 1 WHERE run_id = $1 AND step = $2", [runId, step]);
      return def.run({
        input: run.input,
        deps: Object.fromEntries(deps.rows.map((d) => [d.step, d.output])),
        runId,
        step,
        attempt: job.attempts,
        idempotencyKey: `${runId}:${step}`,
        signal: ctx.signal,
        log: ctx.log,
      });
    },
  };

  /**
   * Recovery sweep (INV-20, INV-21). Idempotent and safe to run anywhere, any number of times:
   *  - a queued step whose job is dead → step dead, run failed;
   *  - a dead step whose job was requeued (operator) → step queued, run running again;
   *  - a pending step whose dependencies all succeeded but has no job → enqueue it (repair).
   */
  const reconcile: Cadence["reconcile"] = async () =>
    withTx(pool, async (tx) => {
      const failed = await tx.query(
        `WITH s AS (
           UPDATE cadence_steps st SET state = 'dead', finished_at = now() FROM bb_jobs j
            WHERE st.job_id = j.id AND st.state = 'queued' AND j.state IN ('dead', 'cancelled')
           RETURNING st.run_id, st.step, j.last_error)
         UPDATE cadence_runs r SET state = 'failed', finished_at = now(), error = 'step ' || s.step || ' failed: ' || coalesce(s.last_error, '?')
           FROM s WHERE r.id = s.run_id AND r.state = 'running' RETURNING r.id`,
      );
      const revived = await tx.query(
        `WITH s AS (
           UPDATE cadence_steps st SET state = 'queued', finished_at = NULL FROM bb_jobs j
            WHERE st.job_id = j.id AND st.state = 'dead' AND j.state IN ('available', 'running')
           RETURNING st.run_id)
         UPDATE cadence_runs r SET state = 'running', finished_at = NULL, error = NULL FROM s WHERE r.id = s.run_id AND r.state = 'failed' RETURNING r.id`,
      );
      const orphans = await tx.query(
        `SELECT s.run_id, s.step, r.workflow FROM cadence_steps s JOIN cadence_runs r ON r.id = s.run_id
          WHERE r.state = 'running' AND s.state = 'pending'
            AND NOT EXISTS (SELECT 1 FROM cadence_steps d WHERE d.run_id = s.run_id AND d.step = ANY(s.deps) AND d.state <> 'succeeded')
          LIMIT 100 FOR UPDATE OF r SKIP LOCKED`,
      );
      let repaired = 0;
      for (const o of orphans.rows) {
        const wf = registry.get(o.workflow);
        if (!wf) continue;
        await enqueueStep(tx, wf, o.run_id, o.step);
        repaired++;
      }
      // A run whose last step completed while the run was not 'running' (e.g. revived) is finished here.
      const maybeDone = await tx.query(
        `SELECT r.id FROM cadence_runs r WHERE r.state = 'running'
            AND NOT EXISTS (SELECT 1 FROM cadence_steps s WHERE s.run_id = r.id AND s.state <> 'succeeded') LIMIT 100`,
      );
      for (const r of maybeDone.rows) await finishIfDone(tx, r.id);
      return { failed: failed.rowCount ?? 0, revived: revived.rowCount ?? 0, repaired };
    });

  const retryRun: Cadence["retryRun"] = async (runId) => {
    await withTx(pool, async (tx) => {
      const r = (await tx.query("SELECT state FROM cadence_runs WHERE id = $1 FOR UPDATE", [runId])).rows[0];
      if (!r) throw new NotFound(`run ${runId}`);
      if (r.state !== "failed") throw new InvalidState(`run ${runId} is ${r.state}; only failed runs can be retried`);
      await tx.query(
        `UPDATE bb_jobs SET state = 'available', run_at = now(), max_attempts = attempts + attempt_budget, finished_at = NULL, updated_at = now()
          WHERE state = 'dead' AND id IN (SELECT job_id FROM cadence_steps WHERE run_id = $1 AND state = 'dead')`,
        [runId],
      );
    });
    await reconcile();
    return getRunOrThrow(pool, runId);
  };

  const cancelRun: Cadence["cancelRun"] = async (runId) => {
    await withTx(pool, async (tx) => {
      const r = (await tx.query("SELECT state FROM cadence_runs WHERE id = $1 FOR UPDATE", [runId])).rows[0];
      if (!r) throw new NotFound(`run ${runId}`);
      if (r.state !== "running" && r.state !== "failed") throw new InvalidState(`run ${runId} is ${r.state}`);
      await tx.query("UPDATE cadence_runs SET state = 'cancelled', finished_at = now() WHERE id = $1", [runId]);
      await tx.query(
        `UPDATE bb_jobs SET state = 'cancelled', finished_at = now(), updated_at = now()
          WHERE state IN ('available', 'dead') AND id IN (SELECT job_id FROM cadence_steps WHERE run_id = $1)`,
        [runId],
      );
      await tx.query("UPDATE cadence_steps SET state = 'cancelled' WHERE run_id = $1 AND state IN ('pending', 'dead')", [runId]);
    });
    return getRunOrThrow(pool, runId);
  };

  return {
    workflows: registry,
    queue,
    task: { name: "cadence-reconcile", everyMs: opts.reconcileEveryMs ?? 500, run: () => reconcile() },
    start,
    retryRun,
    cancelRun,
    reconcile,
  };
}

async function getRunOrThrow(db: Queryable, id: string): Promise<Run> {
  const r = await getRun(db, id);
  if (!r) throw new NotFound(`run ${id}`);
  return r;
}

export async function getRun(db: Queryable, id: string): Promise<(Run & { steps: StepView[] }) | null> {
  const r = await db.query("SELECT * FROM cadence_runs WHERE id = $1", [id]);
  if (!r.rows[0]) return null;
  const s = await db.query(
    `SELECT s.*, j.state AS job_state, j.attempts, j.last_error FROM cadence_steps s LEFT JOIN bb_jobs j ON j.id = s.job_id WHERE s.run_id = $1`,
    [id],
  );
  const graph = r.rows[0].graph as Record<string, string[]>;
  const order = validateGraph(graph);
  const byStep = new Map(s.rows.map((x) => [x.step as string, x]));
  return {
    ...toRun(r.rows[0]),
    steps: order.map((name) => {
      const x = byStep.get(name)!;
      return {
        step: name,
        deps: x.deps,
        state: stepState(x.state, x.job_state, x.attempts ?? 0),
        jobId: x.job_id === null ? null : String(x.job_id),
        attempts: x.attempts ?? 0,
        executions: x.executions,
        output: x.output,
        lastError: x.last_error ?? null,
        finishedAt: x.finished_at,
      };
    }),
  };
}

function stepState(state: string, job: JobState | null, attempts: number): StepView["state"] {
  if (state !== "queued") return state as StepView["state"];
  if (job === "running") return "running";
  if (job === "available") return attempts > 0 ? "retrying" : "queued";
  if (job === "dead") return "dead";
  return "queued";
}

export async function listRuns(db: Queryable, f: { state?: RunState; workflow?: string; limit?: number } = {}): Promise<Array<Run & { progress: { done: number; total: number } }>> {
  const where: string[] = [];
  const args: unknown[] = [];
  if (f.state) where.push(`r.state = $${args.push(f.state)}`);
  if (f.workflow) where.push(`r.workflow = $${args.push(f.workflow)}`);
  const lim = `$${args.push(Math.min(Math.max(f.limit ?? 50, 1), 500))}`;
  const r = await db.query(
    `SELECT r.*, (SELECT count(*) FILTER (WHERE state = 'succeeded') FROM cadence_steps s WHERE s.run_id = r.id)::int AS done,
            (SELECT count(*) FROM cadence_steps s WHERE s.run_id = r.id)::int AS total
       FROM cadence_runs r ${where.length ? "WHERE " + where.join(" AND ") : ""} ORDER BY r.created_at DESC, r.id LIMIT ${lim}`,
    args,
  );
  return r.rows.map((x) => ({ ...toRun(x), progress: { done: x.done, total: x.total } }));
}

export async function runStats(db: Queryable): Promise<Record<RunState, number>> {
  const r = await db.query("SELECT state, count(*)::int AS n FROM cadence_runs GROUP BY state");
  const out: Record<RunState, number> = { running: 0, succeeded: 0, failed: 0, cancelled: 0 };
  for (const x of r.rows) out[x.state as RunState] = x.n;
  return out;
}
