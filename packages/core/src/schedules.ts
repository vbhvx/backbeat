import { nextCron, parseCron } from "./cron.js";
import { isConnectionError, type Pool, type Queryable } from "./db.js";
import { NotFound, ValidationError } from "./errors.js";
import { enqueue } from "./jobs.js";

export type Schedule = {
  name: string;
  queue: string;
  kind: string;
  payload: unknown;
  cron: string | null;
  everyMs: number | null;
  enabled: boolean;
  nextRunAt: Date;
  lastRunAt: Date | null;
  lastJobId: string | null;
};

export type ScheduleInput = { name: string; queue: string; kind: string; payload?: unknown; cron?: string; everyMs?: number; enabled?: boolean };

function nextFire(s: { cron: string | null; every_ms: number | null }, after: Date): Date {
  if (s.cron) return nextCron(s.cron, after);
  return new Date(after.getTime() + Number(s.every_ms));
}

const toSchedule = (r: Record<string, any>): Schedule => ({
  name: r.name,
  queue: r.queue,
  kind: r.kind,
  payload: r.payload,
  cron: r.cron,
  everyMs: r.every_ms,
  enabled: r.enabled,
  nextRunAt: r.next_run_at,
  lastRunAt: r.last_run_at,
  lastJobId: r.last_job_id === null ? null : String(r.last_job_id),
});

/** Create or replace a recurring schedule (cron XOR everyMs). The first fire is the next one after now. */
export async function upsertSchedule(db: Queryable, input: ScheduleInput): Promise<Schedule> {
  if ((input.cron === undefined) === (input.everyMs === undefined)) throw new ValidationError("give exactly one of cron or everyMs");
  if (input.cron !== undefined) {
    try {
      parseCron(input.cron);
    } catch (e) {
      throw new ValidationError((e as Error).message);
    }
  }
  if (input.everyMs !== undefined && (!Number.isInteger(input.everyMs) || input.everyMs < 1000)) throw new ValidationError("everyMs must be an integer >= 1000");
  const now = (await db.query<{ now: Date }>("SELECT now() AS now")).rows[0]!.now;
  const next = nextFire({ cron: input.cron ?? null, every_ms: input.everyMs ?? null }, now);
  const r = await db.query(
    `INSERT INTO bb_schedules (name, queue, kind, payload, cron, every_ms, enabled, next_run_at)
     VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, $8)
     ON CONFLICT (name) DO UPDATE SET queue = EXCLUDED.queue, kind = EXCLUDED.kind, payload = EXCLUDED.payload,
       cron = EXCLUDED.cron, every_ms = EXCLUDED.every_ms, enabled = EXCLUDED.enabled, next_run_at = EXCLUDED.next_run_at
     RETURNING *`,
    [input.name, input.queue, input.kind, JSON.stringify(input.payload ?? {}), input.cron ?? null, input.everyMs ?? null, input.enabled ?? true, next],
  );
  return toSchedule(r.rows[0]);
}

export async function listSchedules(db: Queryable): Promise<Schedule[]> {
  const r = await db.query("SELECT * FROM bb_schedules ORDER BY name");
  return r.rows.map(toSchedule);
}

export async function deleteSchedule(db: Queryable, name: string): Promise<void> {
  const r = await db.query("DELETE FROM bb_schedules WHERE name = $1", [name]);
  if (r.rowCount === 0) throw new NotFound(`schedule ${name}`);
}

/**
 * Fire every due schedule once (INV-9). Rows are locked with SKIP LOCKED and each fire time maps to
 * the idempotency key `sched:<name>:<fire time in epoch microseconds>`, so concurrent schedulers create one job per fire
 * time. Missed fire times (scheduler down) are coalesced: one job, then the next future fire time.
 */
export async function tickSchedules(pool: Pool): Promise<number> {
  const c = await pool.connect();
  let broken: Error | undefined;
  let fired = 0;
  try {
    await c.query("BEGIN");
    const r = await c.query(
      `SELECT *, now() AS db_now, (extract(epoch FROM next_run_at) * 1000000)::bigint::text AS fire_us FROM bb_schedules WHERE enabled AND next_run_at <= now()
        ORDER BY next_run_at LIMIT 100 FOR UPDATE SKIP LOCKED`,
    );
    for (const s of r.rows) {
      const fireAt: Date = s.next_run_at;
      const job = await enqueue(c, {
        queue: s.queue,
        kind: s.kind,
        payload: s.payload,
        // Microsecond-exact: a millisecond key could merge two distinct fire times.
        idempotencyKey: `sched:${s.name}:${s.fire_us}`,
      });
      const after: Date = s.db_now > fireAt ? s.db_now : fireAt;
      await c.query("UPDATE bb_schedules SET next_run_at = $2, last_run_at = next_run_at, last_job_id = $3 WHERE name = $1", [s.name, nextFire(s, after), job.id]);
      if (job.created) fired++;
    }
    await c.query("COMMIT");
    return fired;
  } catch (e) {
    await c.query("ROLLBACK").catch(() => undefined);
    broken = isConnectionError(e) ? (e as Error) : undefined;
    throw e;
  } finally {
    c.release(broken);
  }
}
