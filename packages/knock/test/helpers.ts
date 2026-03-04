import { createServer, type IncomingMessage, type Server } from "node:http";
import { applySchemas, coreSchemaSql, createPool, silentLogger, Worker, type Pool } from "@backbeat/core";
import { DELIVER_QUEUE, deliveryQueue, inboxSchemaSql, knockSchemaSql } from "../src/index.js";

export const DATABASE_URL = process.env.TEST_DATABASE_URL ?? "";
if (!DATABASE_URL) throw new Error("set TEST_DATABASE_URL to a throwaway Postgres database (it is wiped)");

export async function freshPool(max = 20): Promise<Pool> {
  const pool = createPool(DATABASE_URL, max, "knock-test");
  await pool.query("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  await applySchemas(pool, [coreSchemaSql(), knockSchemaSql(), inboxSchemaSql()]);
  return pool;
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export async function until(pred: () => Promise<boolean>, timeoutMs = 20_000): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (await pred()) return;
    await sleep(50);
  }
  throw new Error("condition not met in time");
}

export type Received = { headers: IncomingMessage["headers"]; body: string; at: number };
export type Receiver = { url: string; received: Received[]; respond: (r: Received) => Promise<number> | number; close(): Promise<void>; server: Server };

/** A real HTTP receiver on a random port. `respond` decides the status code for each request. */
export async function startReceiver(respond: Receiver["respond"] = () => 200): Promise<Receiver> {
  const rec: Receiver = { url: "", received: [], respond, close: async () => undefined, server: undefined as unknown as Server };
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", async () => {
      const r: Received = { headers: req.headers, body: Buffer.concat(chunks).toString("utf8"), at: Date.now() };
      rec.received.push(r);
      try {
        const status = await rec.respond(r);
        if (!res.destroyed) res.writeHead(status).end(String(status));
      } catch {
        res.destroy();
      }
    });
  });
  server.keepAliveTimeout = 1;
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const addr = server.address();
  if (!addr || typeof addr === "string") throw new Error("no address");
  rec.url = `http://127.0.0.1:${addr.port}/hook`;
  rec.server = server;
  rec.close = () =>
    new Promise((r) => {
      server.closeAllConnections();
      server.close(() => r());
    });
  return rec;
}

export function knockWorker(pool: Pool): Worker {
  return new Worker({ pool, queues: { [DELIVER_QUEUE]: deliveryQueue(pool, { concurrency: 16 }) }, pollMs: 20, reapIntervalMs: 100, scheduler: false, log: silentLogger }).start();
}

export const fastRetry = { kind: "fixed" as const, baseMs: 30, capMs: 30, jitter: "none" as const };
