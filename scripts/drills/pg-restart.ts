/**
 * Drill: restart Postgres under load (INV-3, INV-7, INV-13, INV-20, NFR-3).
 * An API and 3 workers run while clients enqueue jobs, emit webhooks (to the API's own demo
 * receiver) and start workflows. Postgres is stopped with `-m immediate` (crash: no checkpoint,
 * WAL recovery on start), kept down for 3 s, and started again, twice.
 * Pass: no process died; every acknowledged job, delivery and run completes; invariants hold.
 *
 *   DRILL_DATABASE_URL=...  DRILL_PGDATA=<data dir>  DRILL_PG_OPTS="-p 55501 -k /tmp/sock -c listen_addresses=''"
 *   npm run drill:pg-restart -- [restarts=2] [downMs=3000]
 * Only run this against a throwaway Postgres you started yourself.
 */
import { execFileSync } from "node:child_process";
import { H, jobInvariants, report, reset, sleep, startApi, startWorker, stop, until, type Proc } from "./lib.js";

const PGDATA = process.env.DRILL_PGDATA;
const PGOPTS = process.env.DRILL_PG_OPTS;
const PG_CTL = `${process.env.PG_BIN ?? "/opt/homebrew/bin"}/pg_ctl`;
if (!PGDATA || !PGOPTS) {
  console.error("DRILL_PGDATA and DRILL_PG_OPTS are required (the drill stops and starts that server)");
  process.exit(2);
}
const RESTARTS = Number(process.argv[2] ?? 2);
const DOWN_MS = Number(process.argv[3] ?? 3000);
const PORT = 18_516;
const base = `http://127.0.0.1:${PORT}`;

const db = await reset();
const api: Proc = await startApi(PORT);
const workers: Proc[] = [];
for (let i = 0; i < 3; i++) workers.push(await startWorker(`w${i}`, { DRILL_CONCURRENCY: "8" }));
const ep = await (await fetch(`${base}/v1/endpoints`, { method: "POST", headers: H, body: JSON.stringify({ url: `${base}/demo/receiver/ok`, backoff: { kind: "exponential", baseMs: 200, capMs: 2000, jitter: "full" }, maxAttempts: 20 }) })).json();
if (!ep.endpoint) throw new Error(JSON.stringify(ep));

let stopping = false;
const stats = { sent: 0, retriedErrors: 0 };
const ackedJobs = new Set<string>();
const ackedEvents = new Set<string>();
const ackedRuns = new Set<string>();
async function post(path: string, body: unknown): Promise<any> {
  for (;;) {
    try {
      const r = await fetch(`${base}${path}`, { method: "POST", headers: H, body: JSON.stringify(body), signal: AbortSignal.timeout(5000) });
      if (r.status < 300) return r.json();
      stats.retriedErrors++;
    } catch {
      stats.retriedErrors++;
    }
    await sleep(200);
  }
}
const client = async (c: number) => {
  for (let i = 0; !stopping; i++) {
    stats.sent++;
    const key = `c${c}-${i}`;
    if (i % 10 === 0) ackedEvents.add((await post("/v1/events", { type: "drill.event", id: `evt_${c}_${i}`, data: { i } })).event.id);
    else if (i % 25 === 1) ackedRuns.add((await post("/v1/workflows/drill-chain/runs", { input: { ms: 50 }, idempotencyKey: key })).run.id);
    else ackedJobs.add((await post("/v1/jobs", { queue: "drill", kind: "k", payload: { ms: 20 }, idempotencyKey: key, maxAttempts: 25, visibilityMs: 3000, backoff: { kind: "exponential", baseMs: 100, capMs: 2000, jitter: "full" } })).job.id);
    await sleep(10);
  }
};
const clients = Array.from({ length: 8 }, (_, c) => client(c));
const downs: Array<{ stoppedAt: string; downMs: number; firstSuccessAfterStartMs: number }> = [];
for (let r = 0; r < RESTARTS; r++) {
  await sleep(2500);
  const stoppedAt = new Date().toISOString();
  execFileSync(PG_CTL, ["-D", PGDATA, "stop", "-m", "immediate"], { stdio: "ignore" });
  await sleep(DOWN_MS);
  execFileSync(PG_CTL, ["-D", PGDATA, "-l", `${PGDATA}/../server.log`, "-o", PGOPTS, "-w", "start"], { stdio: "ignore" });
  const t = Date.now();
  // Time until the platform does useful work again: a new job is acknowledged and executed.
  const probe = (await post("/v1/jobs", { queue: "drill", kind: "probe", payload: { ms: 1 } })).job.id as string;
  await until(async () => (await db.query("SELECT state FROM bb_jobs WHERE id = $1", [probe])).rows[0]?.state === "succeeded", 60_000, "probe job after restart");
  downs.push({ stoppedAt, downMs: DOWN_MS, firstSuccessAfterStartMs: Date.now() - t });
}
await sleep(2000);
stopping = true;
await Promise.all(clients);
const alive = [api, ...workers].filter((p) => p.p.exitCode === null && !p.p.signalCode).length;
const died = [api, ...workers].filter((p) => p.p.exitCode !== null || p.p.signalCode).map((p) => ({ name: p.name, code: p.p.exitCode, last: p.lines.filter((l) => !l.startsWith("{")).slice(-12) }));
const drainMs = await until(
  async () =>
    Number((await db.query("SELECT count(*) FROM bb_jobs WHERE state IN ('available', 'running')")).rows[0].count) === 0 &&
    Number((await db.query("SELECT count(*) FROM cadence_runs WHERE state = 'running'")).rows[0].count) === 0,
  120_000,
  "everything drained",
);
const q = async (sql: string, args: unknown[] = []) => (await db.query(sql, args)).rows;
const jobStates = await q("SELECT state, count(*)::int n FROM bb_jobs WHERE queue = 'drill' AND kind = 'k' GROUP BY 1");
const missingJobs = (await q("SELECT count(*)::int n FROM bb_jobs WHERE id = ANY($1::bigint[])", [[...ackedJobs]]))[0].n;
const deliveries = await q("SELECT j.state, count(*)::int n FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id GROUP BY 1");
const runs = await q("SELECT state, count(*)::int n FROM cadence_runs GROUP BY 1");
const inbox = (await q("SELECT count(*)::int n FROM knock_inbox WHERE consumer = 'demo-receiver:ok'"))[0].n;
const dbErrors = [api, ...workers].reduce((n, p) => n + p.lines.filter((l) => /claim failed|failed on a connection error|reaper failed|scheduler failed|cadence-reconcile failed/.test(l)).length, 0);
for (const p of [api, ...workers]) await stop(p);
const checks = [
  { name: "API and all workers survived both restarts (no crash)", ok: alive === 4, detail: died.length ? died : alive },
  { name: "every acknowledged job exists", ok: missingJobs === ackedJobs.size, detail: { acked: ackedJobs.size, found: missingJobs } },
  { name: "every job succeeded (none lost, none dead)", ok: jobStates.length === 1 && jobStates[0].state === "succeeded", detail: jobStates },
  { name: "every webhook delivered", ok: deliveries.length === 1 && deliveries[0].state === "succeeded" && deliveries[0].n === ackedEvents.size, detail: deliveries },
  { name: "receiver processed each event exactly once", ok: inbox === ackedEvents.size, detail: { inbox, events: ackedEvents.size } },
  { name: "every workflow run succeeded", ok: runs.length === 1 && runs[0].state === "succeeded" && runs[0].n === ackedRuns.size, detail: runs },
  ...(await jobInvariants(db, "drill")),
];
await db.end();
report(
  "pg-restart",
  { restarts: RESTARTS, stopMode: "immediate (crash, WAL recovery)", downMs: DOWN_MS, api: 1, workers: 3, clients: 8 },
  { requests: stats.sent, clientRetries: stats.retriedErrors, restarts: downs, connectionErrorsLoggedByProcesses: dbErrors, drainAfterLoadMs: drainMs, jobs: ackedJobs.size, events: ackedEvents.size, runs: ackedRuns.size },
  checks,
);
