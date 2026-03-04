import { listAttempts, type Pool, type Worker } from "@backbeat/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createEndpoint, emit, getDelivery, InvalidStateGuard, listDeliveries, replayDead, replayDelivery, replayEvent, verifyWebhook } from "./imports.js";
import { fastRetry, freshPool, knockWorker, sleep, startReceiver, until, type Receiver } from "./helpers.js";

let pool: Pool;
let worker: Worker;
const receivers: Receiver[] = [];
beforeAll(async () => {
  pool = await freshPool();
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await worker?.stop(1000);
  for (const r of receivers.splice(0)) await r.close();
  await pool.query("TRUNCATE knock_attempts, knock_deliveries, knock_events, knock_endpoints, bb_jobs, bb_attempts CASCADE");
  worker = knockWorker(pool);
});

async function receiver(respond: Receiver["respond"]) {
  const r = await startReceiver(respond);
  receivers.push(r);
  return r;
}
const delivered = (id: string, state = "delivered") => async () => (await getDelivery(pool, id))!.state === state;

describe("Knock delivery", () => {
  it("INV-10: the receiver gets the stored body byte-for-byte, signed, with the stable event id", async () => {
    const rec = await receiver(() => 204);
    const ep = await createEndpoint(pool, { url: rec.url });
    const ev = await emit(pool, { type: "payment.succeeded", data: { amount: 1250, currency: "GBP" } });
    await until(delivered(ev.deliveries[0]!));
    expect(rec.received.length).toBe(1);
    const got = rec.received[0]!;
    expect(got.body).toBe(ev.body);
    expect(got.headers["knock-event-id"]).toBe(ev.id);
    expect(got.headers["content-type"]).toBe("application/json");
    const v = verifyWebhook({ secret: ep.secret, rawBody: got.body, headers: got.headers as Record<string, string> });
    expect(v).toMatchObject({ ok: true, eventId: ev.id });
  });

  it("INV-12/INV-13: a receiver failing 3 times gets the same id and body on attempt 4, freshly signed each time", async () => {
    let n = 0;
    const rec = await receiver(() => (++n <= 3 ? 503 : 200));
    const ep = await createEndpoint(pool, { url: rec.url, backoff: fastRetry });
    const ev = await emit(pool, { type: "order.paid", data: { order: 7 } });
    await until(delivered(ev.deliveries[0]!));
    expect(rec.received.length).toBe(4);
    expect(new Set(rec.received.map((r) => r.body))).toEqual(new Set([ev.body]));
    expect(new Set(rec.received.map((r) => r.headers["knock-event-id"]))).toEqual(new Set([ev.id]));
    expect(rec.received.map((r) => r.headers["knock-delivery-attempt"])).toEqual(["1", "2", "3", "4"]);
    for (const r of rec.received) expect(verifyWebhook({ secret: ep.secret, rawBody: r.body, headers: r.headers as Record<string, string> }).ok).toBe(true);
    const d = await getDelivery(pool, ev.deliveries[0]!);
    expect(d!.attemptLog.map((a) => a.statusCode)).toEqual([503, 503, 503, 200]);
  });

  it("INV-5/INV-13: an endpoint that is always down ends dead after its attempt limit, with every attempt logged", async () => {
    const ep = await createEndpoint(pool, { url: "http://127.0.0.1:9/closed-port", maxAttempts: 4, backoff: fastRetry, timeoutMs: 500 });
    const ev = await emit(pool, { type: "x.y", data: {} });
    await until(delivered(ev.deliveries[0]!, "dead"));
    const d = await getDelivery(pool, ev.deliveries[0]!);
    expect(d!.attempts).toBe(4);
    expect(d!.attemptLog.length).toBe(4);
    expect(d!.attemptLog.every((a) => a.statusCode === null && /ECONNREFUSED|fetch failed/.test(a.error ?? ""))).toBe(true);
    expect((await listDeliveries(pool, { state: "dead", endpointId: ep.id })).length).toBe(1);
  });

  it("a slow receiver times out, the attempt is recorded as a timeout, and a later attempt succeeds", async () => {
    let n = 0;
    const rec = await receiver(async () => {
      if (++n === 1) await sleep(1500);
      return 200;
    });
    await createEndpoint(pool, { url: rec.url, timeoutMs: 300, backoff: fastRetry });
    const ev = await emit(pool, { type: "x.y", data: {} });
    await until(delivered(ev.deliveries[0]!));
    const d = await getDelivery(pool, ev.deliveries[0]!);
    expect(d!.attemptLog[0]!.error).toBe("timeout after 300 ms");
    expect(d!.attemptLog[0]!.durationMs).toBeLessThan(1200);
    expect(d!.attemptLog.at(-1)!.statusCode).toBe(200);
  });

  it("only 2xx counts: 3xx and 4xx are retried", async () => {
    const codes = [302, 400, 410, 201];
    const rec = await receiver(() => codes.shift() ?? 200);
    await createEndpoint(pool, { url: rec.url, backoff: fastRetry });
    const ev = await emit(pool, { type: "x.y", data: {} });
    await until(delivered(ev.deliveries[0]!));
    expect((await getDelivery(pool, ev.deliveries[0]!))!.attemptLog.map((a) => a.statusCode)).toEqual([302, 400, 410, 201]);
  });

  it("INV-16: replay of a dead delivery after the receiver recovers: same event id and body, history kept", async () => {
    let up = false;
    const rec = await receiver(() => (up ? 200 : 500));
    const ep = await createEndpoint(pool, { url: rec.url, maxAttempts: 2, backoff: fastRetry });
    const ev = await emit(pool, { type: "x.y", data: { v: 1 } });
    const id = ev.deliveries[0]!;
    await until(delivered(id, "dead"));
    up = true;
    expect(await replayDead(pool, ep.id)).toBe(1);
    await until(delivered(id));
    const d = await getDelivery(pool, id);
    expect(d!.replays).toBe(1);
    expect(d!.attemptLog.map((a) => a.statusCode)).toEqual([500, 500, 200]);
    expect(new Set(rec.received.map((r) => r.headers["knock-event-id"]))).toEqual(new Set([ev.id]));
    expect(new Set(rec.received.map((r) => r.body))).toEqual(new Set([ev.body]));
    // Replaying a delivered event sends it again (at-least-once; the receiver dedupes).
    const r = await replayEvent(pool, ev.id);
    expect(r.replayed).toEqual([id]);
    await until(async () => rec.received.length === 4);
    await expect(pool.query("UPDATE knock_attempts SET status_code = 1")).rejects.toThrow(/append-only/);
  });

  it("replay of an in-flight delivery is refused", async () => {
    await worker.stop(1000);
    const rec = await receiver(() => 200);
    await createEndpoint(pool, { url: rec.url });
    const ev = await emit(pool, { type: "x.y", data: {} });
    await expect(replayDelivery(pool, ev.deliveries[0]!)).rejects.toBeInstanceOf(InvalidStateGuard);
    expect((await replayEvent(pool, ev.id)).skipped).toEqual(ev.deliveries);
  });

  it("INV-13: a worker crash mid-request redelivers (at-least-once)", async () => {
    await worker.stop(1000);
    const { Worker, silentLogger } = await import("@backbeat/core");
    const { deliveryQueue, DELIVER_QUEUE } = await import("../src/index.js");
    let first = true;
    const rec = await receiver(async () => {
      if (first) {
        first = false;
        crashing.crash(); // the worker dies while the request is in flight
        await sleep(200);
      }
      return 200;
    });
    const crashing = new Worker({ pool, queues: { [DELIVER_QUEUE]: deliveryQueue(pool) }, pollMs: 20, scheduler: false, reaper: false, log: silentLogger });
    await createEndpoint(pool, { url: rec.url, backoff: fastRetry });
    const ev = await emit(pool, { type: "x.y", data: {} });
    await pool.query("UPDATE bb_jobs SET visibility_ms = 300");
    crashing.start();
    await until(async () => rec.received.length === 1);
    worker = knockWorker(pool);
    await until(delivered(ev.deliveries[0]!));
    expect(rec.received.length).toBe(2);
    const d = await getDelivery(pool, ev.deliveries[0]!);
    expect((await listAttempts(pool, d!.jobId)).map((a) => a.outcome)).toEqual(["lease_expired", "succeeded"]);
  });
});
