import { randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { isConnectionError, type Pool } from "./db.js";
import { LeaseLost, PermanentError } from "./errors.js";
import { claim, complete, fail, heartbeat, reapExpired, type ClaimedJob, type SuccessHook } from "./jobs.js";
import { tickSchedules } from "./schedules.js";

export type Logger = (level: "debug" | "info" | "warn" | "error", msg: string, fields?: Record<string, unknown>) => void;

export const jsonLogger =
  (base: Record<string, unknown> = {}, minLevel: "debug" | "info" | "warn" | "error" = "info"): Logger =>
  (level, msg, fields) => {
    const order = { debug: 0, info: 1, warn: 2, error: 3 };
    if (order[level] < order[minLevel]) return;
    process.stdout.write(JSON.stringify({ t: new Date().toISOString(), level, msg, ...base, ...fields }) + "\n");
  };

export const silentLogger: Logger = () => undefined;

export type HandlerContext = {
  /** Aborted when the lease is lost or the handler times out. Pass it to fetch() and friends. */
  signal: AbortSignal;
  attempt: number;
  workerId: string;
  /** Extend the lease now (the worker also does this automatically every visibility/3). */
  heartbeat(): Promise<void>;
  log: Logger;
};

export type Handler = (job: ClaimedJob, ctx: HandlerContext) => Promise<unknown>;

export type QueueConfig = {
  handler: Handler;
  /** Jobs from this queue run at most this many at a time in this process. Default 4. */
  concurrency?: number;
  /** Jobs claimed per round trip (<= free slots). Default = concurrency. */
  batch?: number;
  /**
   * While jobs are in flight, wait until at least this many slots are free before claiming again.
   * Default 1 (claim as soon as any slot frees: lowest latency). Raising it to about batch/2 trades
   * a little pickup latency for far fewer claim round trips on short jobs (see bench/README).
   */
  minClaim?: number;
  /** A handler running longer than this is aborted and the attempt fails. Default 5 minutes. */
  timeoutMs?: number;
  /** Runs inside the completion transaction (fenced by the lease token). */
  onSuccess?: SuccessHook;
};

export type PeriodicTask = { name: string; everyMs: number; run: (pool: Pool) => Promise<unknown> };

export type WorkerOptions = {
  pool: Pool;
  queues: Record<string, QueueConfig>;
  id?: string;
  /** Idle poll interval. Default 200 ms. */
  pollMs?: number;
  /** Run the lease reaper in this process (any number of processes may). Default true, every 1 s. */
  reaper?: boolean;
  reapIntervalMs?: number;
  /** Fire due schedules from this process. Default true, every 1 s. */
  scheduler?: boolean;
  scheduleIntervalMs?: number;
  /** Override the heartbeat period (default: visibility / 3 per job). */
  heartbeatMs?: number;
  tasks?: PeriodicTask[];
  log?: Logger;
};

class Timeout extends Error {
  constructor(ms: number) {
    super(`handler timed out after ${ms} ms`);
    this.name = "Timeout";
  }
}

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

export type WorkerStats = { claimed: number; succeeded: number; failed: number; leaseLost: number; dbErrors: number };

/**
 * Polls its queues, runs handlers with heartbeats and timeouts, and completes or fails each job
 * through the fenced core operations. Many Worker instances, in many processes, can share a database.
 */
export class Worker {
  readonly id: string;
  readonly stats: WorkerStats = { claimed: 0, succeeded: 0, failed: 0, leaseLost: 0, dbErrors: 0 };
  private running = false;
  private crashed = false;
  private loops: Promise<void>[] = [];
  private inflight = new Map<string, number>();
  private active = new Set<Promise<void>>();
  private wakers = new Set<() => void>();
  private readonly log: Logger;

  constructor(private readonly opts: WorkerOptions) {
    this.id = opts.id ?? `${hostname()}:${process.pid}:${randomUUID().slice(0, 8)}`;
    this.log = opts.log ?? jsonLogger({ worker: this.id });
  }

  start(): this {
    if (this.running) return this;
    this.running = true;
    for (const q of Object.keys(this.opts.queues)) {
      this.inflight.set(q, 0);
      this.loops.push(this.queueLoop(q));
    }
    const periodic: PeriodicTask[] = [...(this.opts.tasks ?? [])];
    if (this.opts.reaper !== false)
      periodic.push({
        name: "reaper",
        everyMs: this.opts.reapIntervalMs ?? 1000,
        run: async (pool) => {
          const r = await reapExpired(pool);
          if (r.retried || r.dead) this.log("warn", "reaped expired leases", { retried: r.retried, dead: r.dead, jobs: r.ids.slice(0, 20) });
        },
      });
    if (this.opts.scheduler !== false) periodic.push({ name: "scheduler", everyMs: this.opts.scheduleIntervalMs ?? 1000, run: tickSchedules });
    for (const t of periodic) this.loops.push(this.periodicLoop(t));
    this.log("info", "worker started", { queues: Object.keys(this.opts.queues) });
    return this;
  }

  /** Graceful stop: stop claiming, let in-flight jobs finish (up to timeoutMs), then return. */
  async stop(timeoutMs = 30_000): Promise<void> {
    if (!this.running) return;
    this.running = false;
    this.wakeAll();
    await Promise.race([Promise.all([...this.loops, ...this.active]), sleep(timeoutMs)]);
    this.log("info", "worker stopped", { ...this.stats });
  }

  /**
   * Simulate a crash (tests only): stop everything at once and make every in-flight job abandon
   * its lease without writing anything, exactly as if the process had been killed.
   */
  crash(): void {
    this.crashed = true;
    this.running = false;
    this.wakeAll();
  }

  private wakeAll(): void {
    for (const w of this.wakers) w();
    this.wakers.clear();
  }

  /** Sleep until `ms` passes or something wakes the worker (a free slot, stop). */
  private nap(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(t);
        this.wakers.delete(done);
        resolve();
      };
      const t = setTimeout(done, ms);
      this.wakers.add(done);
    });
  }

  private async periodicLoop(t: PeriodicTask): Promise<void> {
    while (this.running) {
      try {
        await t.run(this.opts.pool);
      } catch (e) {
        this.stats.dbErrors++;
        this.log(isConnectionError(e) ? "warn" : "error", `${t.name} failed`, { err: String(e) });
      }
      await this.nap(t.everyMs);
    }
  }

  private async queueLoop(queue: string): Promise<void> {
    const cfg = this.opts.queues[queue]!;
    const concurrency = cfg.concurrency ?? 4;
    const batch = cfg.batch ?? concurrency;
    const minClaim = Math.min(Math.max(1, cfg.minClaim ?? 1), batch);
    let errorDelay = 100;
    while (this.running) {
      const inflight = this.inflight.get(queue) ?? 0;
      const free = concurrency - inflight;
      if (free <= 0 || (inflight > 0 && free < minClaim)) {
        await this.nap(1000);
        continue;
      }
      let jobs: ClaimedJob[];
      try {
        jobs = await claim(this.opts.pool, { queues: [queue], workerId: this.id, limit: Math.min(free, batch) });
        errorDelay = 100;
      } catch (e) {
        this.stats.dbErrors++;
        this.log("warn", "claim failed; backing off", { queue, err: String(e), retryInMs: errorDelay });
        await this.nap(errorDelay);
        errorDelay = Math.min(errorDelay * 2, 2000);
        continue;
      }
      if (this.crashed) return; // a crash between claim and run: the leases simply expire
      this.stats.claimed += jobs.length;
      for (const job of jobs) {
        this.inflight.set(queue, (this.inflight.get(queue) ?? 0) + 1);
        const p: Promise<void> = this.run(job, cfg).finally(() => {
          this.inflight.set(queue, (this.inflight.get(queue) ?? 1) - 1);
          this.active.delete(p);
          this.wakeAll();
        });
        this.active.add(p);
      }
      if (jobs.length === 0) await this.nap(this.opts.pollMs ?? 200);
    }
  }

  /** Retry a write through transient connection errors (Postgres restarting). */
  private async durable<T>(what: string, job: ClaimedJob, fn: () => Promise<T>): Promise<T | "lease-lost"> {
    for (let i = 0, delay = 100; ; i++, delay = Math.min(delay * 2, 2000)) {
      if (this.crashed) return "lease-lost";
      try {
        return await fn();
      } catch (e) {
        if (e instanceof LeaseLost) {
          // On a retry this usually means our first try committed and the reply was lost.
          this.stats.leaseLost++;
          this.log(i === 0 ? "warn" : "info", `${what}: lease lost, result discarded`, { job: job.id, retry: i });
          return "lease-lost";
        }
        if (!isConnectionError(e) || i >= 30) throw e;
        this.stats.dbErrors++;
        this.log("warn", `${what} failed on a connection error; retrying`, { job: job.id, err: String(e) });
        await sleep(delay);
      }
    }
  }

  private async run(job: ClaimedJob, cfg: QueueConfig): Promise<void> {
    const ac = new AbortController();
    const timeoutMs = cfg.timeoutMs ?? 300_000;
    const hbEvery = this.opts.heartbeatMs ?? Math.max(50, Math.floor(job.visibilityMs / 3));
    let lost = false;
    const hb = setInterval(() => {
      if (this.crashed) return;
      heartbeat(this.opts.pool, job).catch((e) => {
        if (e instanceof LeaseLost) {
          lost = true;
          ac.abort(e);
        }
      });
    }, hbEvery);
    let timer: NodeJS.Timeout | undefined;
    const ctx: HandlerContext = {
      signal: ac.signal,
      attempt: job.attempts,
      workerId: this.id,
      heartbeat: async () => {
        await heartbeat(this.opts.pool, job);
      },
      log: this.log,
    };
    let result: unknown;
    let error: unknown;
    try {
      result = await new Promise<unknown>((resolve, reject) => {
        timer = setTimeout(() => {
          const err = new Timeout(timeoutMs);
          ac.abort(err);
          reject(err);
        }, timeoutMs);
        ac.signal.addEventListener("abort", () => reject(ac.signal.reason));
        cfg.handler(job, ctx).then(resolve, reject);
      });
    } catch (e) {
      error = e ?? new Error("handler failed");
    } finally {
      clearInterval(hb);
      clearTimeout(timer);
    }
    if (this.crashed) return;
    if (lost) {
      this.stats.leaseLost++;
      this.log("warn", "lease lost while running; result discarded", { job: job.id });
      return;
    }
    if (error === undefined) {
      try {
        const r = await this.durable("complete", job, () => complete(this.opts.pool, job, result, cfg.onSuccess));
        if (r !== "lease-lost") this.stats.succeeded++;
        return;
      } catch (e) {
        error = new Error(`completion failed: ${String((e as Error)?.message ?? e)}`);
      }
    }
    this.stats.failed++;
    const msg = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
    try {
      const r = await this.durable("fail", job, () => fail(this.opts.pool, job, msg, { permanent: error instanceof PermanentError }));
      if (r !== "lease-lost") this.log(r.state === "dead" ? "warn" : "info", r.state === "dead" ? "job dead-lettered" : "job failed; will retry", { job: job.id, queue: job.queue, attempt: job.attempts, err: msg, retryInMs: r.delayMs });
    } catch (e) {
      // The lease will expire and the reaper will retry or dead-letter the job (INV-3).
      this.log("error", "could not record failure; lease will expire", { job: job.id, err: String(e) });
    }
  }
}
