/**
 * API process: Fastify on /v1, the console and landing page, and the demo webhook receiver.
 *   DATABASE_URL=... BACKBEAT_TOKEN=... node --import tsx apps/platform/src/api.ts
 */
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { createPool } from "@backbeat/core";
import { loadConfig } from "./config.js";
import { migrate } from "./db.js";
import { buildApp } from "./http/app.js";
import { buildCadence } from "./registry.js";

const here = dirname(fileURLToPath(import.meta.url));
const cfg = loadConfig();
const pool = createPool(cfg.databaseUrl, Number(process.env.PG_POOL ?? 20), "backbeat-api");
await migrate(pool);
const webRoot = cfg.webRoot ?? join(here, "../../web/dist");
const { fastify } = await buildApp({ pool, cadence: buildCadence(pool), token: cfg.token, allowPrivateWebhooks: cfg.allowPrivateWebhooks, webRoot, logger: process.env.LOG_REQUESTS === "1" });
await fastify.listen({ port: cfg.port, host: cfg.host });
process.stdout.write(JSON.stringify({ msg: "listening", url: `http://${cfg.host}:${cfg.port}`, pid: process.pid, auth: cfg.token ? "bearer" : "open" }) + "\n");

const shutdown = async () => {
  await fastify.close();
  await pool.end();
  process.exit(0);
};
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
