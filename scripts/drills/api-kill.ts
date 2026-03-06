/**
 * Drill: kill -9 the API mid-request (INV-6, INV-7, INV-14).
 * 16 clients hammer POST /v1/jobs and POST /v1/events, each with its own idempotency key or event id,
 * retrying the SAME key on any network error or 5xx. The API is SIGKILLed and restarted 6 times.
 * Pass: every key that was acknowledged exists exactly once; every request eventually succeeded;
 * every event has exactly its deliveries and delivery jobs (the outbox committed atomically).
 *   DRILL_DATABASE_URL=... npm run drill:api-kill -- [kills=6]
 */
import { H, kill9, report, reset, sleep, startApi, stop, type Proc } from "./lib.js";

const KILLS = Number(process.argv[2] ?? 6);
const PORT = 18_515;
const base = `http://127.0.0.1:${PORT}`;
const db = await reset();
let api: Proc = await startApi(PORT);
// One endpoint, never delivered to in this drill (no workers): we only check the outbox rows.
await fetch(`${base}/v1/endpoints`, { method: "POST", headers: H, body: JSON.stringify({ url: "http://127.0.0.1:9/never" }) });

let stopping = false;
const stats = { requests: 0, networkErrors: 0, serverErrors: 0, created201: 0, replayed200AfterError: 0, replayed200: 0 };
const acked = new Map<string, string>(); // key -> job id or event id
const keys: string[] = [];

async function send(kind: "job" | "event", key: string): Promise<void> {
  let hadError = false;
  for (;;) {
    stats.requests++;
    try {
      const res =
        kind === "job"
          ? await fetch(`${base}/v1/jobs`, { method: "POST", headers: H, body: JSON.stringify({ queue: "drill-api", kind: "k", payload: { key }, idempotencyKey: key }), signal: AbortSignal.timeout(5000) })
          : await fetch(`${base}/v1/events`, { method: "POST", headers: H, body: JSON.stringify({ type: "drill.event", id: key, data: { key } }), signal: AbortSignal.timeout(5000) });
      if (res.status >= 500) {
        stats.serverErrors++;
        hadError = true;
        await sleep(50);
        continue;
      }
      const j = (await res.json()) as { job?: { id: string }; event?: { id: string } };
      if (res.status === 201) stats.created201++;
      else if (res.status === 200) {
        stats.replayed200++;
        if (hadError) stats.replayed200AfterError++; // the first attempt committed but its reply was lost
      } else throw new Error(`unexpected ${res.status}`);
      acked.set(key, (j.job?.id ?? j.event?.id)!);
      return;
    } catch (e) {
      if ((e as Error).message.startsWith("unexpected")) throw e;
      stats.networkErrors++;
      hadError = true;
      await sleep(50 + Math.random() * 100);
    }
  }
}

const client = async (c: number) => {
  for (let i = 0; !stopping; i++) {
    const key = `c${c}-${i}`;
    keys.push(key);
    await send(c % 4 === 0 ? "event" : "job", c % 4 === 0 ? `evt_${key.replace("-", "_")}` : key);
  }
};
const clients = Array.from({ length: 16 }, (_, c) => client(c));
const restartMs: number[] = [];
for (let k = 0; k < KILLS; k++) {
  await sleep(800 + Math.random() * 700);
  await kill9(api);
  const t = Date.now();
  api = await startApi(PORT);
  restartMs.push(Date.now() - t);
}
await sleep(500);
stopping = true;
await Promise.all(clients);
await stop(api);

const jobs = (await db.query("SELECT idempotency_key, count(*)::int n FROM bb_jobs WHERE queue = 'drill-api' GROUP BY 1")).rows;
const events = (await db.query("SELECT e.id, (SELECT count(*) FROM knock_deliveries d WHERE d.event_id = e.id)::int d FROM knock_events e")).rows;
const deliveryJobs = (await db.query("SELECT count(*)::int n FROM bb_jobs WHERE queue = 'knock.deliver'")).rows[0].n;
const jobKeys = keys.filter((k) => !k.startsWith("c0-") && !k.startsWith("c4-") && !k.startsWith("c8-") && !k.startsWith("c12-"));
const missing = [...acked.keys()].filter((k) => (k.startsWith("evt_") ? !events.some((e) => e.id === k) : !jobs.some((j) => j.idempotency_key === k)));
const dupJobs = jobs.filter((j) => j.n !== 1);
await db.end();
report(
  "api-kill",
  { clients: 16, kills: KILLS, restart: "immediately after SIGKILL", retryPolicy: "same idempotency key / event id until 2xx" },
  { ...stats, acknowledged: acked.size, jobsInDb: jobs.length, eventsInDb: events.length, apiRestartMs: restartMs },
  [
    { name: "every request was eventually acknowledged", ok: acked.size === keys.length, detail: { acked: acked.size, sent: keys.length } },
    { name: "INV-7: every acknowledged job/event is in the database", ok: missing.length === 0, detail: missing.slice(0, 5) },
    { name: "INV-6: no idempotency key produced two jobs", ok: dupJobs.length === 0 && jobs.length === jobKeys.length, detail: { dup: dupJobs.length, jobs: jobs.length, keys: jobKeys.length } },
    { name: "INV-14: every event has exactly one delivery and one delivery job", ok: events.every((e) => e.d === 1) && deliveryJobs === events.length, detail: { events: events.length, deliveryJobs } },
    { name: "some requests really were cut off mid-flight", ok: stats.networkErrors > 0, detail: stats.networkErrors },
  ],
);
