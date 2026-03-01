/**
 * Seed demo data through the libraries so every console screen has something real on it.
 *   DATABASE_URL=... PUBLIC_URL=http://127.0.0.1:8080 npm run demo
 * Start the API (for the demo receiver) and at least one worker to watch it all move.
 */
import { createPool, enqueue, enqueueMany, setQueuePaused, upsertSchedule } from "@backbeat/core";
import { createEndpoint, emit } from "@backbeat/knock";
import { migrate } from "../db.js";
import { buildCadence } from "../registry.js";

const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL is required");
const base = process.env.PUBLIC_URL ?? "http://127.0.0.1:8080";
const pool = createPool(url, 5);
await migrate(pool);

const fast = { kind: "exponential" as const, baseMs: 1000, capMs: 8000, jitter: "full" as const };
await enqueueMany(pool, Array.from({ length: 120 }, (_, i) => ({ queue: "emails", kind: i % 3 ? "receipt" : "password-reset", payload: { to: `customer${i}@example.test` }, delayMs: i * 150, backoff: fast })));
await enqueueMany(pool, Array.from({ length: 12 }, (_, i) => ({ queue: "reports", kind: "monthly-statement", payload: { account: `acct_${1000 + i}` }, delayMs: i * 1500 })));
await enqueueMany(pool, Array.from({ length: 20 }, (_, i) => ({ queue: "flaky", kind: "sync-crm", payload: { contact: i, failRate: 0.8 }, maxAttempts: 3, backoff: { kind: "fixed", baseMs: 1500, capMs: 1500, jitter: "none" } })));
for (let i = 0; i < 4; i++) await enqueue(pool, { queue: "flaky", kind: "import-row", payload: { row: i, permanent: true } });
await setQueuePaused(pool, "exports", true);
await enqueueMany(pool, Array.from({ length: 8 }, (_, i) => ({ queue: "exports", kind: "csv-export", payload: { n: i } })));
await upsertSchedule(pool, { name: "digest-every-minute", queue: "emails", kind: "digest", payload: { to: "ops@example.test" }, everyMs: 60_000 });
await upsertSchedule(pool, { name: "nightly-statements", queue: "reports", kind: "nightly-statement", cron: "0 2 * * *" });

const quick = { kind: "exponential" as const, baseMs: 1500, capMs: 6000, jitter: "full" as const };
await createEndpoint(pool, { url: `${base}/demo/receiver/ok`, eventTypes: ["payment.*", "refund.*"], description: "billing service", backoff: quick });
await createEndpoint(pool, { url: `${base}/demo/receiver/flaky`, eventTypes: ["*"], description: "CRM (fails twice per event)", backoff: quick });
await createEndpoint(pool, { url: `${base}/demo/receiver/down`, eventTypes: ["invoice.*"], description: "legacy ERP (down)", maxAttempts: 4, backoff: quick });
const types = ["payment.succeeded", "payment.failed", "refund.created", "invoice.paid", "invoice.overdue"];
for (let i = 0; i < 24; i++) await emit(pool, { type: types[i % types.length]!, data: { id: `obj_${i}`, amount: 1200 + i * 75, currency: "GBP" } });

const cadence = buildCadence(pool);
for (let i = 0; i < 6; i++) await cadence.start("order-fulfilment", { order: `ord_${7310 + i}`, amount: 2500 + i * 410, failRate: 0.15 });
await cadence.start("nightly-report", { day: "2026-12-08" });
await cadence.start("nightly-report", { day: "2026-12-07", failRate: 1 });
await pool.end();
console.log(`seeded demo data; receivers at ${base}/demo/receiver/*`);
