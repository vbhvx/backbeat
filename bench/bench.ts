/**
 * Benchmarks. Measured, not estimated: every number printed comes from this run.
 *   BENCH_DATABASE_URL=... npm run bench            (the database is WIPED)
 * Writes bench/results/bench.json and prints a Markdown table for the README.
 */
import { createServer } from "node:http";
import { cpus, platform, release, totalmem } from "node:os";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { createCadence, defineWorkflow, STEP_QUEUE } from "@backbeat/cadence";
import { claim, complete, createPool, enqueue, enqueueMany, silentLogger, Worker, type Pool } from "@backbeat/core";
import { createEndpoint, DELIVER_QUEUE, deliveryQueue, emit } from "@backbeat/knock";
import { resetDatabase } from "../apps/platform/src/db.js";
import { buildApp } from "../apps/platform/src/http/app.js";
import { buildCadence } from "../apps/platform/src/registry.js";

const here = dirname(fileURLToPath(import.meta.url));
const url = process.env.BENCH_DATABASE_URL;
if (!url) throw new Error("BENCH_DATABASE_URL is required (it is wiped)");
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function pct(xs: number[], p: number): number {
  if (xs.length === 0) return 0;
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!;
}
const r1 = (x: number) => Math.round(x * 10) / 10;

async function fresh(max = 40): Promise<Pool> {
  const pool = createPool(url!, max, "bench");
  await resetDatabase(pool);
  return pool;
}

async function waitDrained(pool: Pool, queue: string, total: number): Promise<void> {
  for (;;) {
    const n = Number((await pool.query("SELECT count(*) FROM bb_jobs WHERE queue = $1 AND state = 'succeeded'", [queue])).rows[0].count);
    if (n >= total) return;
    await sleep(20);
  }
}

const results: Record<string, unknown> = {};

// 1. Enqueue throughput ---------------------------------------------------------------------
{
  const pool = await fresh();
  const N = 20_000;
  const C = 16;
  let next = 0;
  const lat: number[] = [];
  const t0 = performance.now();
  await Promise.all(
    Array.from({ length: C }, async () => {
      while (next < N) {
        next++;
        const s = performance.now();
        await enqueue(pool, { queue: "b", kind: "k", payload: { n: next } });
        lat.push(performance.now() - s);
      }
    }),
  );
  const single = N / ((performance.now() - t0) / 1000);
  const B = 1000;
  const M = 200_000;
  const t1 = performance.now();
  for (let i = 0; i < M; i += B) await enqueueMany(pool, Array.from({ length: B }, (_, j) => ({ queue: "b2", kind: "k", payload: { n: i + j } })));
  const batched = M / ((performance.now() - t1) / 1000);
  results.enqueue = { singleRowJobsPerSec: Math.round(single), singleRowConcurrency: C, singleRowLatencyMs: { p50: r1(pct(lat, 50)), p99: r1(pct(lat, 99)) }, batchedJobsPerSec: Math.round(batched), batchSize: B, jobs: { single: N, batched: M } };
  console.log("enqueue", results.enqueue);
  await pool.end();
}

// 2. Claim + complete throughput (no-op handler, Worker runtime) ------------------------------
{
  const configs = [
    { workers: 1, concurrency: 32, batch: 32, minClaim: 1 },
    { workers: 1, concurrency: 32, batch: 32, minClaim: 16 },
    { workers: 4, concurrency: 32, batch: 32, minClaim: 1 },
    { workers: 4, concurrency: 32, batch: 32, minClaim: 16 },
    { workers: 4, concurrency: 64, batch: 64, minClaim: 32 },
  ];
  const out: unknown[] = [];
  for (const cfg of configs) {
    const pool = await fresh(60);
    const N = 50_000;
    for (let i = 0; i < N; i += 1000) await enqueueMany(pool, Array.from({ length: 1000 }, () => ({ queue: "tp", kind: "noop" })));
    await pool.query("VACUUM ANALYZE bb_jobs");
    const t0 = performance.now();
    const ws = Array.from({ length: cfg.workers }, () =>
      new Worker({ pool, queues: { tp: { concurrency: cfg.concurrency, batch: cfg.batch, minClaim: cfg.minClaim, handler: async () => undefined } }, pollMs: 10, reaper: false, scheduler: false, log: silentLogger }).start(),
    );
    await waitDrained(pool, "tp", N);
    const secs = (performance.now() - t0) / 1000;
    await Promise.all(ws.map((w) => w.stop()));
    out.push({ ...cfg, jobs: N, jobsPerSec: Math.round(N / secs) });
    console.log("throughput", out.at(-1));
    await pool.end();
  }
  // Raw loop: one claimer, claim 100 at a time, complete each (no Worker overhead).
  const pool = await fresh();
  const N = 20_000;
  for (let i = 0; i < N; i += 1000) await enqueueMany(pool, Array.from({ length: 1000 }, () => ({ queue: "raw", kind: "noop" })));
  const t0 = performance.now();
  for (;;) {
    const jobs = await claim(pool, { queues: ["raw"], workerId: "raw", limit: 100 });
    if (jobs.length === 0) break;
    await Promise.all(jobs.map((j) => complete(pool, j)));
  }
  out.push({ rawLoop: "claim 100, complete in parallel", jobs: N, jobsPerSec: Math.round(N / ((performance.now() - t0) / 1000)) });
  console.log("throughput", out.at(-1));
  await pool.end();
  results.claimComplete = out;
}

// 3. End-to-end latency at a steady rate --------------------------------------------------------
{
  const out: unknown[] = [];
  for (const pollMs of [50, 200]) {
    const pool = await fresh();
    const w = new Worker({ pool, queues: { lat: { concurrency: 16, handler: async () => undefined } }, pollMs, reaper: false, scheduler: false, log: silentLogger }).start();
    const RATE = 200;
    const SECS = 10;
    for (let i = 0; i < RATE * SECS; i++) {
      void enqueue(pool, { queue: "lat", kind: "k" });
      await sleep(1000 / RATE);
    }
    await waitDrained(pool, "lat", RATE * SECS);
    await w.stop();
    const r = (
      await pool.query(
        `SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY extract(epoch FROM started_at - created_at) * 1000) AS pickup,
                percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000) AS done
           FROM bb_jobs WHERE queue = 'lat'`,
      )
    ).rows[0];
    out.push({ rate: RATE, seconds: SECS, pollMs, enqueueToStartMs: { p50: r1(r.pickup[0]), p95: r1(r.pickup[1]), p99: r1(r.pickup[2]) }, enqueueToDoneMs: { p50: r1(r.done[0]), p95: r1(r.done[1]), p99: r1(r.done[2]) } });
    console.log("latency", out.at(-1));
    await pool.end();
  }
  results.latency = out;
}

// 4. HTTP API: POST /v1/jobs -------------------------------------------------------------------
{
  const pool = await fresh();
  const { fastify } = await buildApp({ pool, cadence: buildCadence(pool), token: "bench" });
  await fastify.listen({ port: 0, host: "127.0.0.1" });
  const port = (fastify.server.address() as { port: number }).port;
  const out: unknown[] = [];
  for (const C of [1, 16, 64]) {
    const N = C === 1 ? 2000 : 10_000;
    let next = 0;
    const lat: number[] = [];
    const t0 = performance.now();
    await Promise.all(
      Array.from({ length: C }, async () => {
        while (next < N) {
          const i = next++;
          const s = performance.now();
          const r = await fetch(`http://127.0.0.1:${port}/v1/jobs`, { method: "POST", headers: { "content-type": "application/json", authorization: "Bearer bench" }, body: JSON.stringify({ queue: "http", kind: "k", payload: { i }, idempotencyKey: `c${C}-${i}` }) });
          await r.arrayBuffer();
          if (r.status !== 201) throw new Error(`status ${r.status}`);
          lat.push(performance.now() - s);
        }
      }),
    );
    out.push({ concurrency: C, requests: N, requestsPerSec: Math.round(N / ((performance.now() - t0) / 1000)), latencyMs: { p50: r1(pct(lat, 50)), p95: r1(pct(lat, 95)), p99: r1(pct(lat, 99)) } });
    console.log("http", out.at(-1));
  }
  results.http = { endpoint: "POST /v1/jobs (idempotency key, bearer auth, zod validation)", runs: out };
  await fastify.close();
  await pool.end();
}

// 5. Knock: signed deliveries to a local receiver ----------------------------------------------
{
  const pool = await fresh();
  let received = 0;
  const server = createServer((req, res) => {
    req.resume();
    req.on("end", () => {
      received++;
      res.writeHead(204).end();
    });
  });
  server.keepAliveTimeout = 5000;
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const port = (server.address() as { port: number }).port;
  await createEndpoint(pool, { url: `http://127.0.0.1:${port}/hook` });
  const N = 5000;
  for (let i = 0; i < N; i += 100) await Promise.all(Array.from({ length: 100 }, (_, j) => emit(pool, { type: "bench.event", data: { n: i + j } })));
  const t0 = performance.now();
  const w = new Worker({ pool, queues: { [DELIVER_QUEUE]: deliveryQueue(pool, { concurrency: 64 }) }, pollMs: 10, reaper: false, scheduler: false, log: silentLogger }).start();
  await waitDrained(pool, DELIVER_QUEUE, N);
  const secs = (performance.now() - t0) / 1000;
  await w.stop();
  const d = (await pool.query("SELECT percentile_cont(ARRAY[0.5, 0.99]) WITHIN GROUP (ORDER BY duration_ms) p FROM knock_attempts")).rows[0].p;
  results.knock = { deliveries: N, workerConcurrency: 64, deliveriesPerSec: Math.round(N / secs), httpAttemptMs: { p50: r1(d[0]), p99: r1(d[1]) }, received, note: "backlog drained from a standing start; includes signing, HTTP POST and attempt logging" };
  console.log("knock", results.knock);
  server.close();
  await pool.end();
}

// 6. Cadence: diamond workflows with no-op steps -------------------------------------------------
{
  const pool = await fresh();
  const noop = async () => ({ ok: true });
  const wf = defineWorkflow({ name: "bench-diamond", steps: { a: { run: noop }, b: { deps: ["a"], run: noop }, c: { deps: ["a"], run: noop }, d: { deps: ["b", "c"], run: noop } } });
  const cad = createCadence(pool, [wf], { concurrency: 32 });
  const N = 1000;
  const t0 = performance.now();
  const w = new Worker({ pool, queues: { [STEP_QUEUE]: cad.queue }, pollMs: 10, reaper: false, scheduler: false, log: silentLogger }).start();
  for (let i = 0; i < N; i += 50) await Promise.all(Array.from({ length: 50 }, () => cad.start("bench-diamond", {})));
  for (;;) {
    const n = Number((await pool.query("SELECT count(*) FROM cadence_runs WHERE state = 'succeeded'")).rows[0].count);
    if (n === N) break;
    await sleep(20);
  }
  const secs = (performance.now() - t0) / 1000;
  await w.stop();
  const r = (await pool.query("SELECT percentile_cont(ARRAY[0.5, 0.99]) WITHIN GROUP (ORDER BY extract(epoch FROM finished_at - created_at) * 1000) p FROM cadence_runs")).rows[0].p;
  results.cadence = { runs: N, stepsPerRun: 4, workerConcurrency: 32, runsPerSec: Math.round(N / secs), stepsPerSec: Math.round((4 * N) / secs), runStartToDoneMs: { p50: r1(r[0]), p99: r1(r[1]) } };
  console.log("cadence", results.cadence);
  await pool.end();
}

// Setup -----------------------------------------------------------------------------------------
const meta = createPool(url, 1);
const pg = (await meta.query("SELECT version() v, current_setting('fsync') fsync, current_setting('synchronous_commit') sc, current_setting('shared_buffers') sb, current_setting('max_connections') mc, current_setting('wal_sync_method') ws")).rows[0];
await meta.end();
const setup = {
  at: new Date().toISOString(),
  machine: `${cpus()[0]?.model} (${cpus().length} cores), ${Math.round(totalmem() / 2 ** 30)} GB, ${platform()} ${release()}`,
  node: process.version,
  postgres: pg.v.split(",")[0],
  postgresConfig: { fsync: pg.fsync, synchronous_commit: pg.sc, wal_sync_method: pg.ws, shared_buffers: pg.sb, max_connections: pg.mc, connection: "unix socket, same machine" },
  note: "Benchmark client, workers and Postgres share one laptop; workers run in the benchmark process.",
};
mkdirSync(join(here, "results"), { recursive: true });
writeFileSync(join(here, "results/bench.json"), JSON.stringify({ setup, results }, null, 2) + "\n");
console.log(JSON.stringify(setup, null, 2));
process.exit(0);
