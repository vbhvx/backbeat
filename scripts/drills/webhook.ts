/**
 * Drill: slow, failing, down and dead webhook receivers (INV-5, INV-10..INV-16).
 * 200 events fan out to four real HTTP receivers run by this script:
 *   slow    answers after 0-2.5 s; the endpoint timeout is 1 s, so many attempts time out
 *   flaky   50% answer 500 before processing, 20% process and THEN answer 500 (the ack is lost)
 *   outage  refuses connections for the first 8 s, then comes up
 *   dead    always 503 with a 3-attempt limit: everything dead-letters; then it is fixed and the
 *           dead deliveries are replayed through the API
 * Two delivery workers run; one is SIGKILLed mid-run. Every receiver verifies every request and
 * dedupes on the event id.
 * Pass: every event reaches every receiver, every request verifies, each receiver applies each
 * event exactly once, the dead endpoint dead-letters after exactly 3 attempts and replay delivers.
 *   DRILL_DATABASE_URL=... npm run drill:webhook -- [events=200]
 */
import { createServer, type Server } from "node:http";
import { verifyWebhook } from "@backbeat/knock";
import { H, kill9, report, reset, sleep, startApi, startWorker, stop, until, type Proc } from "./lib.js";

const EVENTS = Number(process.argv[2] ?? 200);
const PORT = 18_517;
const base = `http://127.0.0.1:${PORT}`;

type Rx = { name: string; secret: string; port: number; server: Server; requests: number; invalid: Record<string, number>; seen: Set<string>; effects: number; behave: () => Promise<"process-ok" | "fail-before" | "process-then-fail"> };
function receiver(name: string, behave: Rx["behave"]): Rx {
  const rx: Rx = { name, secret: "", port: 0, server: undefined as unknown as Server, requests: 0, invalid: {}, seen: new Set(), effects: 0, behave };
  rx.server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", async () => {
      rx.requests++;
      const raw = Buffer.concat(chunks);
      const v = verifyWebhook({ secret: rx.secret, rawBody: raw, headers: req.headers as Record<string, string> });
      if (!v.ok) {
        rx.invalid[v.reason] = (rx.invalid[v.reason] ?? 0) + 1;
        return res.writeHead(400).end();
      }
      const what = await rx.behave();
      if (what === "fail-before") return res.writeHead(500).end();
      // Idempotent consumer: apply the effect once per event id.
      if (!rx.seen.has(v.eventId)) {
        rx.seen.add(v.eventId);
        rx.effects++;
      }
      if (!res.destroyed) res.writeHead(what === "process-then-fail" ? 500 : 200).end();
    });
  });
  rx.server.keepAliveTimeout = 1;
  return rx;
}
const listen = (rx: Rx, port = 0) => new Promise<void>((r) => rx.server.listen(port, "127.0.0.1", () => ((rx.port = (rx.server.address() as { port: number }).port), r())));

let deadFixed = false;
const rxs = {
  slow: receiver("slow", async () => (await sleep(Math.random() * 2500), "process-ok")),
  flaky: receiver("flaky", async () => {
    const r = Math.random();
    return r < 0.5 ? "fail-before" : r < 0.7 ? "process-then-fail" : "process-ok";
  }),
  outage: receiver("outage", async () => "process-ok"),
  dead: receiver("dead", async () => (deadFixed ? "process-ok" : "fail-before")),
};
await listen(rxs.slow);
await listen(rxs.flaky);
await listen(rxs.dead);
await listen(rxs.outage);
const outagePort = rxs.outage.port;
await new Promise<void>((r) => rxs.outage.server.close(() => r())); // down until t = 8 s

const db = await reset();
const api: Proc = await startApi(PORT);
const workers: Proc[] = [await startWorker("w0", { WORKER_QUEUES: "knock.deliver", KNOCK_CONCURRENCY: "32" }), await startWorker("w1", { WORKER_QUEUES: "knock.deliver", KNOCK_CONCURRENCY: "32" })];
const conf: Record<string, Record<string, unknown>> = {
  slow: { timeoutMs: 1000, maxAttempts: 15, backoff: { kind: "exponential", baseMs: 200, capMs: 2000, jitter: "full" } },
  flaky: { maxAttempts: 25, backoff: { kind: "exponential", baseMs: 100, capMs: 1000, jitter: "full" } },
  outage: { maxAttempts: 25, timeoutMs: 1000, backoff: { kind: "exponential", baseMs: 300, capMs: 2000, jitter: "equal" } },
  dead: { maxAttempts: 3, backoff: { kind: "fixed", baseMs: 100, capMs: 100, jitter: "none" } },
};
const ep: Record<string, string> = {};
for (const [name, rx] of Object.entries(rxs)) {
  const r = await (await fetch(`${base}/v1/endpoints`, { method: "POST", headers: H, body: JSON.stringify({ url: `http://127.0.0.1:${name === "outage" ? outagePort : rx.port}/hook`, ...conf[name] }) })).json();
  rx.secret = r.endpoint.secret;
  ep[name] = r.endpoint.id;
}
const t0 = Date.now();
const eventIds: string[] = [];
await Promise.all(
  Array.from({ length: 8 }, async (_, c) => {
    for (let i = c; i < EVENTS; i += 8) {
      const r = await (await fetch(`${base}/v1/events`, { method: "POST", headers: H, body: JSON.stringify({ type: "payment.succeeded", data: { n: i, amount: 100 + i } }) })).json();
      eventIds.push(r.event.id);
    }
  }),
);
await sleep(1500);
await kill9(workers.shift()!); // a delivery worker dies mid-flight
workers.push(await startWorker("w2", { WORKER_QUEUES: "knock.deliver", KNOCK_CONCURRENCY: "32" }));
await sleep(Math.max(0, 8000 - (Date.now() - t0)));
await listen(rxs.outage, outagePort);
const outageUpAt = Date.now() - t0;

const count = async (endpoint: string, state: string) => Number((await db.query(`SELECT count(*) FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id WHERE d.endpoint_id = $1 AND j.state = $2`, [endpoint, state])).rows[0].count);
await until(async () => (await count(ep.dead!, "dead")) === EVENTS, 120_000, "dead endpoint dead-lettered everything");
const deadAttempts = (await db.query("SELECT j.attempts, count(*)::int n FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id WHERE d.endpoint_id = $1 GROUP BY 1", [ep.dead])).rows;
const deadRequestsBeforeFix = rxs.dead.requests;
deadFixed = true;
const dead = (await (await fetch(`${base}/v1/deliveries?state=dead&endpoint=${ep.dead}&limit=500`, { headers: H })).json()).deliveries as Array<{ id: string }>;
for (const d of dead) await fetch(`${base}/v1/deliveries/${d.id}/replay`, { method: "POST", headers: H });
const drainMs = await until(
  async () => Number((await db.query("SELECT count(*) FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id WHERE j.state <> 'succeeded'")).rows[0].count) === 0,
  180_000,
  "every delivery delivered",
);
const elapsed = Date.now() - t0;
const attempts = (await db.query(`SELECT d.endpoint_id, count(*)::int n, count(*) FILTER (WHERE a.error LIKE 'timeout%')::int timeouts, count(*) FILTER (WHERE a.status_code >= 500)::int http5xx, count(*) FILTER (WHERE a.status_code IS NULL AND a.error NOT LIKE 'timeout%')::int connfail FROM knock_attempts a JOIN knock_deliveries d ON d.id = a.delivery_id GROUP BY 1`)).rows;
const byEp = Object.fromEntries(Object.entries(ep).map(([n, id]) => [n, attempts.find((a) => a.endpoint_id === id)]));
const lat = (await db.query(`SELECT percentile_cont(ARRAY[0.5, 0.99]) WITHIN GROUP (ORDER BY extract(epoch FROM j.finished_at - e.created_at) * 1000) AS p FROM knock_deliveries d JOIN bb_jobs j ON j.id = d.job_id JOIN knock_events e ON e.id = d.event_id WHERE d.endpoint_id = $1`, [ep.slow])).rows[0].p;
for (const w of workers) await stop(w);
await stop(api);
for (const rx of Object.values(rxs)) rx.server.close();

const checks = [
  ...Object.values(rxs).map((rx) => ({ name: `${rx.name}: all ${EVENTS} events applied exactly once`, ok: rx.seen.size === EVENTS && rx.effects === EVENTS && eventIds.every((id) => rx.seen.has(id)), detail: { unique: rx.seen.size, effects: rx.effects, requests: rx.requests } })),
  { name: "every request carried a valid, fresh signature (0 rejected)", ok: Object.values(rxs).every((rx) => Object.keys(rx.invalid).length === 0), detail: Object.fromEntries(Object.values(rxs).map((rx) => [rx.name, rx.invalid])) },
  // Attempts are counted at claim, so an attempt in flight on the SIGKILLed worker counts without
  // reaching the receiver: the receiver sees at most 3 requests per event, never more.
  { name: "dead endpoint: every delivery dead after exactly 3 attempts, never more than 3 requests per event", ok: deadAttempts.length === 1 && deadAttempts[0].attempts === 3 && deadAttempts[0].n === EVENTS && deadRequestsBeforeFix <= 3 * EVENTS, detail: { deadAttempts, deadRequestsBeforeFix } },
  { name: "replay delivered every dead-lettered event", ok: dead.length === EVENTS, detail: dead.length },
  { name: "slow endpoint really timed out and was retried", ok: (byEp.slow?.timeouts ?? 0) > 0, detail: byEp.slow },
  { name: "flaky endpoint really sent duplicates (lost acks) that dedupe absorbed", ok: rxs.flaky.requests > EVENTS && rxs.flaky.effects === EVENTS, detail: { requests: rxs.flaky.requests } },
  { name: "outage endpoint really refused connections, then caught up", ok: (byEp.outage?.connfail ?? 0) > 0, detail: byEp.outage },
];
await db.end();
report(
  "webhook",
  { events: EVENTS, endpoints: conf, workers: 2, workerKilledAtMs: 1500, outageMs: 8000 },
  { elapsedMs: elapsed, outageUpAtMs: outageUpAt, drainAfterReplayMs: drainMs, attemptsByEndpoint: byEp, receiverRequests: Object.fromEntries(Object.values(rxs).map((rx) => [rx.name, rx.requests])), slowEndpointEventToDeliveredMs: { p50: Math.round(lat?.[0] ?? 0), p99: Math.round(lat?.[1] ?? 0) } },
  checks,
);
