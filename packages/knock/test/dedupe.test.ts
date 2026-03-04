import type { Pool } from "@backbeat/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createDedupe, createEndpoint, emit, getDelivery, verifyWebhook } from "../src/index.js";
import { fastRetry, freshPool, knockWorker, startReceiver, until } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool(40);
  await pool.query("CREATE TABLE ledger (event_id text, amount int)");
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await pool.query("TRUNCATE knock_inbox, ledger, knock_attempts, knock_deliveries, knock_events, knock_endpoints, bb_jobs, bb_attempts CASCADE");
});

describe("INV-15 idempotent consumer", () => {
  it("30 concurrent deliveries of one event id apply the effect once", async () => {
    const d = createDedupe(pool, "billing");
    const rs = await Promise.all(Array.from({ length: 30 }, () => d.process("evt_x", (tx) => tx.query("INSERT INTO ledger VALUES ('evt_x', 100)"))));
    expect(rs.filter((r) => !r.duplicate).length).toBe(1);
    expect((await pool.query("SELECT count(*)::int n FROM ledger")).rows[0].n).toBe(1);
  });

  it("a failed effect is not recorded, so the next delivery processes it", async () => {
    const d = createDedupe(pool, "billing");
    await expect(d.process("evt_y", async () => Promise.reject(new Error("db busy")))).rejects.toThrow();
    const r = await d.process("evt_y", (tx) => tx.query("INSERT INTO ledger VALUES ('evt_y', 5)"));
    expect(r.duplicate).toBe(false);
    expect((await d.process("evt_y", async () => 1)).duplicate).toBe(true);
  });

  it("consumers are independent", async () => {
    expect((await createDedupe(pool, "a").process("evt_z", async () => 1)).duplicate).toBe(false);
    expect((await createDedupe(pool, "b").process("evt_z", async () => 1)).duplicate).toBe(false);
  });

  it("end to end: a receiver that processes then answers 500 gets redeliveries, but books the payment once", async () => {
    const dedupe = createDedupe(pool, "merchant");
    let secret = "";
    let calls = 0;
    const rec = await startReceiver(async (r) => {
      const v = verifyWebhook({ secret, rawBody: r.body, headers: r.headers as Record<string, string> });
      if (!v.ok) return 400;
      await dedupe.process(v.eventId, (tx) => tx.query("INSERT INTO ledger VALUES ($1, $2)", [v.eventId, (v.event.data as { amount: number }).amount]));
      return ++calls < 3 ? 500 : 200; // the response is lost twice after the effect committed
    });
    secret = (await createEndpoint(pool, { url: rec.url, backoff: fastRetry })).secret;
    const w = knockWorker(pool);
    const ev = await emit(pool, { type: "payment.succeeded", data: { amount: 4200 } });
    await until(async () => (await getDelivery(pool, ev.deliveries[0]!))!.state === "delivered");
    await w.stop(1000);
    await rec.close();
    expect(rec.received.length).toBe(3);
    expect((await pool.query("SELECT event_id, amount FROM ledger")).rows).toEqual([{ event_id: ev.id, amount: 4200 }]);
  });
});
