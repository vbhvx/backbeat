import { withTx, type Pool } from "@backbeat/core";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createEndpoint, emit, getEvent, listEndpoints, setEndpointEnabled, typeMatches } from "../src/index.js";
import { freshPool } from "./helpers.js";

let pool: Pool;
beforeAll(async () => {
  pool = await freshPool();
});
afterAll(async () => {
  await pool.end();
});
beforeEach(async () => {
  await pool.query("TRUNCATE knock_attempts, knock_deliveries, knock_events, knock_endpoints, bb_jobs, bb_attempts CASCADE");
});

describe("INV-14 transactional emission (outbox)", () => {
  it("rolled back with the caller's transaction: no event, no delivery, no job", async () => {
    await createEndpoint(pool, { url: "http://127.0.0.1:9/hook" });
    await pool.query("CREATE TABLE IF NOT EXISTS orders (id text PRIMARY KEY)");
    await expect(
      withTx(pool, async (tx) => {
        await tx.query("INSERT INTO orders VALUES ('o1')");
        await emit(tx, { type: "order.created", data: { id: "o1" }, id: "evt_rollback" });
        throw new Error("business rule failed after emit");
      }),
    ).rejects.toThrow();
    const counts = await pool.query(
      "SELECT (SELECT count(*) FROM orders)::int o, (SELECT count(*) FROM knock_events)::int e, (SELECT count(*) FROM knock_deliveries)::int d, (SELECT count(*) FROM bb_jobs)::int j",
    );
    expect(counts.rows[0]).toEqual({ o: 0, e: 0, d: 0, j: 0 });
  });

  it("committed with the caller's transaction: event, one delivery and one job per matching endpoint", async () => {
    await createEndpoint(pool, { url: "http://127.0.0.1:9/a", eventTypes: ["payment.*"] });
    await createEndpoint(pool, { url: "http://127.0.0.1:9/b", eventTypes: ["refund.created"] });
    await createEndpoint(pool, { url: "http://127.0.0.1:9/c" });
    const off = await createEndpoint(pool, { url: "http://127.0.0.1:9/d" });
    await setEndpointEnabled(pool, off.id, false);
    const ev = await withTx(pool, (tx) => emit(tx, { type: "payment.succeeded", data: { amount: 100 } }));
    expect(ev.deliveries.length).toBe(2); // a (prefix) and c (*)
    const j = await pool.query("SELECT queue, state, payload FROM bb_jobs ORDER BY id");
    expect(j.rows.map((r) => [r.queue, r.state])).toEqual([
      ["knock.deliver", "available"],
      ["knock.deliver", "available"],
    ]);
    const got = await getEvent(pool, ev.id);
    expect(got!.deliveries.map((d) => d.state)).toEqual(["pending", "pending"]);
    expect(JSON.parse(got!.body)).toMatchObject({ id: ev.id, type: "payment.succeeded", data: { amount: 100 } });
  });

  it("emitting with your own id is idempotent", async () => {
    await createEndpoint(pool, { url: "http://127.0.0.1:9/a" });
    const a = await emit(pool, { type: "x.y", data: 1, id: "evt_same" });
    const b = await emit(pool, { type: "x.y", data: 2, id: "evt_same" });
    expect(b.created).toBe(false);
    expect(b.body).toBe(a.body);
    expect(b.deliveries).toEqual(a.deliveries);
    expect((await pool.query("SELECT count(*)::int n FROM bb_jobs")).rows[0].n).toBe(1);
  });

  it("INV-16: events are immutable", async () => {
    const e = await emit(pool, { type: "x.y", data: 1 });
    await expect(pool.query("UPDATE knock_events SET body = '{}' WHERE id = $1", [e.id])).rejects.toThrow(/immutable/);
  });

  it("validates endpoints and types; never returns secrets from list", async () => {
    await expect(createEndpoint(pool, { url: "ftp://x" })).rejects.toThrow(/http/);
    await expect(createEndpoint(pool, { url: "http://127.0.0.1/x", allowPrivate: false })).rejects.toThrow(/private/);
    await expect(createEndpoint(pool, { url: "http://10.1.2.3/x", allowPrivate: false })).rejects.toThrow(/private/);
    await expect(createEndpoint(pool, { url: "https://u:p@example.com/x" })).rejects.toThrow(/credentials/);
    await expect(createEndpoint(pool, { url: "https://example.com/x", secret: "short" })).rejects.toThrow(/32/);
    await expect(emit(pool, { type: "Bad Type", data: 1 })).rejects.toThrow(/type/);
    const ep = await createEndpoint(pool, { url: "https://example.com/x" });
    expect(ep.secret).toMatch(/^whsec_/);
    expect(JSON.stringify(await listEndpoints(pool))).not.toContain(ep.secret);
  });

  it("type filters", () => {
    expect(typeMatches(["*"], "a.b")).toBe(true);
    expect(typeMatches(["a.*"], "a.b")).toBe(true);
    expect(typeMatches(["a.*"], "b.a")).toBe(false);
    expect(typeMatches(["a.b"], "a.bc")).toBe(false);
  });
});
