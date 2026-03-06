/**
 * Drill: kill -9 workers mid-job (INV-1, INV-3, INV-5).
 * 4 worker processes chew through 3,000 jobs; every 700 ms one is SIGKILLed and replaced.
 * Pass: every job succeeds exactly once (one succeeded attempt), nothing is lost or dead-lettered,
 * every re-execution is explained by an expired lease, and attempts never overlap.
 *   DRILL_DATABASE_URL=... npm run drill:worker-kill -- [jobs=3000] [kills=10]
 */
import { enqueueMany } from "@backbeat/core";
import { jobInvariants, kill9, report, reset, sleep, startWorker, stop, until, type Proc } from "./lib.js";

const JOBS = Number(process.argv[2] ?? 3000);
const KILLS = Number(process.argv[3] ?? 10);
const db = await reset();
await enqueueMany(
  db,
  Array.from({ length: JOBS }, (_, i) => ({ queue: "drill", kind: "work", payload: { i, ms: 20 + Math.floor(Math.random() * 180) }, visibilityMs: 2000, maxAttempts: 10, backoff: { kind: "fixed", baseMs: 100, capMs: 100, jitter: "none" } })),
);
const workers: Proc[] = [];
for (let i = 0; i < 4; i++) workers.push(await startWorker(`w${i}`, { WORKER_QUEUES: "drill", DRILL_CONCURRENCY: "8" }));
const t0 = Date.now();
let kills = 0;
const inFlightAtKill: number[] = [];
while (kills < KILLS) {
  await sleep(700);
  const running = Number((await db.query("SELECT count(*) FROM bb_jobs WHERE state = 'running'")).rows[0].count);
  if (running === 0 && kills > 0) break;
  const victim = workers.splice(Math.floor(Math.random() * workers.length), 1)[0]!;
  const mine = Number((await db.query("SELECT count(*) FROM bb_jobs WHERE state = 'running' AND lease_owner LIKE $1", [`%:${victim.p.pid}:%`])).rows[0].count);
  inFlightAtKill.push(mine);
  await kill9(victim);
  kills++;
  workers.push(await startWorker(`w-r${kills}`, { WORKER_QUEUES: "drill", DRILL_CONCURRENCY: "8" }));
}
const drainMs = await until(async () => Number((await db.query("SELECT count(*) FROM bb_jobs WHERE state <> 'succeeded'")).rows[0].count) === 0, 120_000, "all jobs succeeded");
const elapsed = Date.now() - t0;
for (const w of workers) await stop(w);

const s = (await db.query("SELECT state, count(*)::int n FROM bb_jobs GROUP BY state")).rows;
const eff = (await db.query("SELECT count(DISTINCT job_id)::int jobs, count(*)::int runs FROM drill_effects")).rows[0];
const redelivered = (await db.query("SELECT count(DISTINCT job_id)::int n FROM bb_attempts WHERE outcome = 'lease_expired'")).rows[0].n;
// Every extra execution must be explained by an attempt whose lease expired (a killed worker).
const unexplained = (
  await db.query(
    `SELECT e.job_id FROM drill_effects e JOIN bb_attempts a ON a.job_id = e.job_id AND a.attempt = e.attempt
      GROUP BY e.job_id HAVING count(*) - 1 > count(*) FILTER (WHERE a.outcome = 'lease_expired')`,
  )
).rows.length;
const recovery = (
  await db.query(
    // reaped: crashed attempt start -> reaper returned it (bounded by visibility + reap interval).
    // waited: reaped -> next claim (time queued behind older due work, FIFO by run_at).
    `SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY reaped) r50, max(reaped) rmax,
            percentile_cont(0.5) WITHIN GROUP (ORDER BY waited) w50, max(waited) wmax FROM (
       SELECT extract(epoch FROM (a.finished_at - a.started_at)) * 1000 AS reaped,
              extract(epoch FROM (b.started_at - a.finished_at)) * 1000 AS waited
         FROM bb_attempts a JOIN bb_attempts b ON b.job_id = a.job_id AND b.attempt = a.attempt + 1
        WHERE a.outcome = 'lease_expired') t`,
  )
).rows[0];
const checks = [
  { name: `all ${JOBS} jobs succeeded (none lost, none dead)`, ok: s.length === 1 && s[0].state === "succeeded" && s[0].n === JOBS, detail: s },
  { name: "every job's handler ran at least once (at-least-once)", ok: eff.jobs === JOBS, detail: eff },
  { name: "every re-execution is explained by a killed worker's expired lease", ok: unexplained === 0, detail: unexplained },
  ...(await jobInvariants(db, "drill")),
];
await db.end();
report(
  "worker-kill",
  { jobs: JOBS, workers: 4, concurrencyPerWorker: 8, visibilityMs: 2000, killEveryMs: 700, kills },
  {
    elapsedMs: elapsed,
    drainAfterLastKillMs: drainMs,
    jobsInFlightOnKilledWorkers: inFlightAtKill,
    jobsRedelivered: redelivered,
    handlerRuns: eff.runs,
    duplicateRuns: eff.runs - JOBS,
    crashedAttemptReapedAfterMs: { p50: Math.round(Number(recovery.r50 ?? 0)), max: Math.round(Number(recovery.rmax ?? 0)) },
    reapedJobQueuedBeforeReclaimMs: { p50: Math.round(Number(recovery.w50 ?? 0)), max: Math.round(Number(recovery.wmax ?? 0)) },
  },
  checks,
);
