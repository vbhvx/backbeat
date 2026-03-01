/**
 * Worker process: runs the demo/drill queues, Knock deliveries and Cadence steps, plus the lease
 * reaper, the scheduler and the Cadence reconciler. Run as many as you like.
 *   DATABASE_URL=... node --import tsx apps/platform/src/worker.ts
 *   WORKER_QUEUES=drill,knock.deliver   (default: all)
 */
import { createPool, jsonLogger, Worker, type QueueConfig } from "@backbeat/core";
import { STEP_QUEUE } from "@backbeat/cadence";
import { DELIVER_QUEUE, deliveryQueue } from "@backbeat/knock";
import { migrate } from "./db.js";
import { demoQueues } from "./demo/handlers.js";
import { buildCadence } from "./registry.js";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL is required");
const pool = createPool(url, Number(process.env.PG_POOL ?? 20), "backbeat-worker");
await migrate(pool);
const cadence = buildCadence(pool);
const all: Record<string, QueueConfig> = {
  ...demoQueues(pool),
  [DELIVER_QUEUE]: deliveryQueue(pool, { concurrency: Number(process.env.KNOCK_CONCURRENCY ?? 16) }),
  [STEP_QUEUE]: cadence.queue,
};
const wanted = process.env.WORKER_QUEUES ? process.env.WORKER_QUEUES.split(",").map((s) => s.trim()) : Object.keys(all);
const queues = Object.fromEntries(wanted.map((q) => [q, all[q]!]).filter(([, c]) => c));
const log = jsonLogger({ pid: process.pid }, (process.env.LOG_LEVEL as "info") ?? "info");
const worker = new Worker({
  pool,
  queues,
  tasks: wanted.includes(STEP_QUEUE) ? [cadence.task] : [],
  pollMs: Number(process.env.POLL_MS ?? 200),
  reapIntervalMs: Number(process.env.REAP_MS ?? 1000),
  log,
}).start();
// Always printed (whatever LOG_LEVEL): supervisors and the drills wait for this line.
process.stdout.write(JSON.stringify({ msg: "ready", pid: process.pid, worker: worker.id, queues: Object.keys(queues) }) + "\n");

const shutdown = async (sig: string) => {
  log("info", "shutting down", { sig });
  await worker.stop(Number(process.env.STOP_TIMEOUT_MS ?? 30_000));
  await pool.end();
  process.exit(0);
};
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
