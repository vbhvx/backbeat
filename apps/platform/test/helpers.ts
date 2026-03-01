import { createPool, silentLogger, Worker, type Pool } from "@backbeat/core";
import { STEP_QUEUE } from "@backbeat/cadence";
import { DELIVER_QUEUE, deliveryQueue } from "@backbeat/knock";
import { resetDatabase } from "../src/db.js";
import { demoQueues } from "../src/demo/handlers.js";
import { buildApp, type App } from "../src/http/app.js";
import { buildCadence } from "../src/registry.js";

export const DATABASE_URL = process.env.TEST_DATABASE_URL ?? "";
if (!DATABASE_URL) throw new Error("set TEST_DATABASE_URL to a throwaway Postgres database (it is wiped)");
export const TOKEN = "test-token-0123456789";
export const auth = { authorization: `Bearer ${TOKEN}` };

export async function setup(): Promise<{ pool: Pool; app: App }> {
  const pool = createPool(DATABASE_URL, 20, "platform-test");
  await resetDatabase(pool);
  const app = await buildApp({ pool, cadence: buildCadence(pool), token: TOKEN });
  return { pool, app };
}

export function allWorker(pool: Pool): Worker {
  const cadence = buildCadence(pool);
  return new Worker({
    pool,
    queues: { ...demoQueues(pool), [DELIVER_QUEUE]: deliveryQueue(pool), [STEP_QUEUE]: cadence.queue },
    tasks: [cadence.task],
    pollMs: 20,
    reapIntervalMs: 100,
    log: silentLogger,
  }).start();
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export async function until(pred: () => Promise<boolean>, timeoutMs = 30_000): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (await pred()) return;
    await sleep(50);
  }
  throw new Error("condition not met in time");
}
