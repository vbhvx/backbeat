/**
 * Drill: kill -9 workers mid-workflow-step (INV-18..INV-21).
 * 150 runs of `drill-chain` (a → b → c, each step 300 ms) on 3 worker processes; every 800 ms one
 * worker is SIGKILLed and replaced, 10 times.
 * Pass: every run succeeds; every step completed exactly once (one succeeded attempt) and its
 * output was written once; a step ran more than once only when its earlier attempt's lease
 * expired (the worker died); no step started before its dependency finished.
 *   DRILL_DATABASE_URL=... npm run drill:workflow -- [runs=150] [kills=10]
 */
import { H, jobInvariants, kill9, report, reset, sleep, startApi, startWorker, stop, until, type Proc } from "./lib.js";

const RUNS = Number(process.argv[2] ?? 150);
const KILLS = Number(process.argv[3] ?? 10);
const PORT = 18_518;
const base = `http://127.0.0.1:${PORT}`;
const db = await reset();
const api: Proc = await startApi(PORT);
const env = { WORKER_QUEUES: "cadence.step", CADENCE_CONCURRENCY: "16" };
const workers: Proc[] = [];
for (let i = 0; i < 3; i++) workers.push(await startWorker(`w${i}`, env));
const t0 = Date.now();
for (let i = 0; i < RUNS; i++) {
  const r = await fetch(`${base}/v1/workflows/drill-chain/runs`, { method: "POST", headers: H, body: JSON.stringify({ input: { ms: 300 }, idempotencyKey: `run-${i}` }) });
  if (r.status !== 201) throw new Error(`start failed: ${r.status} ${await r.text()}`);
}
const killedWhileRunning: number[] = [];
for (let k = 0; k < KILLS; k++) {
  await sleep(800);
  const victim = workers.splice(Math.floor(Math.random() * workers.length), 1)[0]!;
  killedWhileRunning.push(Number((await db.query("SELECT count(*) FROM bb_jobs WHERE state = 'running' AND lease_owner LIKE $1", [`%:${victim.p.pid}:%`])).rows[0].count));
  await kill9(victim);
  workers.push(await startWorker(`w-r${k}`, env));
}
const drainMs = await until(async () => Number((await db.query("SELECT count(*) FROM cadence_runs WHERE state = 'running'")).rows[0].count) === 0, 180_000, "all runs finished");
const elapsed = Date.now() - t0;
for (const w of workers) await stop(w);
await stop(api);

const q = async (sql: string) => (await db.query(sql)).rows;
const runs = await q("SELECT state, count(*)::int n FROM cadence_runs GROUP BY 1");
const execs = await q("SELECT executions, count(*)::int n FROM cadence_steps GROUP BY 1 ORDER BY 1");
// Each step job: executions must equal its claims, and every claim but the last must be a crash.
const unexplained = await q(
  `SELECT s.run_id, s.step FROM cadence_steps s JOIN bb_jobs j ON j.id = s.job_id
    WHERE s.executions > 1 + (SELECT count(*) FROM bb_attempts a WHERE a.job_id = j.id AND a.outcome = 'lease_expired')`,
);
const order = await q(
  `SELECT s.run_id FROM cadence_steps s JOIN cadence_steps d ON d.run_id = s.run_id AND d.step = ANY(s.deps)
     JOIN bb_attempts sa ON sa.job_id = s.job_id JOIN bb_attempts da ON da.job_id = d.job_id AND da.outcome = 'succeeded'
    WHERE sa.started_at < da.finished_at`,
);
const outputs = await q("SELECT count(*)::int n FROM cadence_steps WHERE state = 'succeeded' AND output IS NOT NULL");
const reexecuted = await q("SELECT count(*)::int n FROM cadence_steps WHERE executions > 1");
const checks = [
  { name: `all ${RUNS} runs succeeded`, ok: runs.length === 1 && runs[0].state === "succeeded" && runs[0].n === RUNS, detail: runs },
  { name: "every step succeeded with exactly one stored output", ok: outputs[0].n === RUNS * 3, detail: outputs[0].n },
  { name: "a step re-ran only after its worker died (lease expired)", ok: unexplained.length === 0, detail: unexplained.length },
  { name: "no step started before its dependency succeeded", ok: order.length === 0, detail: order.length },
  { name: "workers really died mid-step", ok: reexecuted[0].n > 0, detail: { reexecutedSteps: reexecuted[0].n } },
  ...(await jobInvariants(db, "cadence.step")),
];
await db.end();
report(
  "workflow",
  { runs: RUNS, workflow: "drill-chain (a → b → c, 300 ms per step)", workers: 3, concurrencyPerWorker: 16, kills: KILLS, killEveryMs: 800, stepVisibilityMs: 2000 },
  { elapsedMs: elapsed, drainAfterLastKillMs: drainMs, stepsInFlightOnKilledWorkers: killedWhileRunning, stepExecutionsHistogram: execs },
  checks,
);
