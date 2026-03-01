import type { Pool } from "@backbeat/core";
import { signedHeaders } from "@backbeat/knock";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { App } from "../src/http/app.js";
import { allWorker, auth, setup, until } from "./helpers.js";

let pool: Pool;
let app: App;
beforeAll(async () => {
  ({ pool, app } = await setup());
});
afterAll(async () => {
  await app.fastify.close();
  await pool.end();
});

const req = (method: "GET" | "POST" | "DELETE", url: string, payload?: unknown, headers: Record<string, string> = auth) =>
  app.fastify.inject({ method, url, payload: payload as never, headers });

describe("INV-22 access", () => {
  it("rejects /v1 without a token or with a wrong one, with a generic 401", async () => {
    for (const h of [{}, { authorization: "Bearer nope" }, { authorization: "Basic abc" }, { authorization: `Bearer ${"x".repeat(5000)}` }]) {
      const r = await req("GET", "/v1/stats", undefined, h as Record<string, string>);
      expect(r.statusCode).toBe(401);
      expect(r.json().error.code).toBe("UNAUTHORIZED");
    }
    expect((await req("GET", "/healthz", undefined, {})).statusCode).toBe(200);
    expect((await req("GET", "/readyz", undefined, {})).statusCode).toBe(200);
  });
});

describe("jobs API", () => {
  it("creates (201), repeats idempotently (200, same id), reads with attempts", async () => {
    const body = { queue: "api", kind: "send", payload: { a: 1 }, idempotencyKey: "k-1" };
    const a = await req("POST", "/v1/jobs", body);
    expect(a.statusCode).toBe(201);
    const b = await req("POST", "/v1/jobs", body);
    expect(b.statusCode).toBe(200);
    expect(b.json().job.id).toBe(a.json().job.id);
    const g = await req("GET", `/v1/jobs/${a.json().job.id}`);
    expect(g.json()).toMatchObject({ job: { queue: "api", state: "available" }, attempts: [] });
    const list = await req("GET", "/v1/jobs?queue=api&state=available");
    expect(list.json().jobs.length).toBe(1);
  });

  it("validates input: unknown fields, bad queue, bad JSON, oversize body", async () => {
    expect((await req("POST", "/v1/jobs", { queue: "Bad!", kind: "k" })).json().error.code).toBe("VALIDATION");
    expect((await req("POST", "/v1/jobs", { queue: "q", kind: "k", extra: 1 })).statusCode).toBe(400);
    expect((await req("POST", "/v1/jobs", { queue: "q", kind: "k", maxAttempts: 0 })).statusCode).toBe(400);
    const bad = await app.fastify.inject({ method: "POST", url: "/v1/jobs", payload: "{not json", headers: { ...auth, "content-type": "application/json" } });
    expect(bad.statusCode).toBe(400);
    const big = await req("POST", "/v1/jobs", { queue: "q", kind: "k", payload: "x".repeat(300_000) });
    expect(big.statusCode).toBe(413);
    expect((await req("GET", "/v1/jobs?state=nope")).statusCode).toBe(400);
  });

  it("404 for unknown ids, 409 for invalid transitions", async () => {
    expect((await req("GET", "/v1/jobs/999999")).statusCode).toBe(404);
    expect((await req("GET", "/v1/jobs/abc")).statusCode).toBe(404);
    const j = (await req("POST", "/v1/jobs", { queue: "api2", kind: "k" })).json().job;
    const r = await req("POST", `/v1/jobs/${j.id}/requeue`);
    expect(r.statusCode).toBe(409);
    expect(r.json().error.code).toBe("INVALID_STATE");
    expect((await req("POST", `/v1/jobs/${j.id}/cancel`)).json().job.state).toBe("cancelled");
  });

  it("queues: stats, pause and resume; dead letters list and bulk requeue", async () => {
    await req("POST", "/v1/queues/api3/pause");
    await req("POST", "/v1/jobs", { queue: "api3", kind: "k" });
    let q = (await req("GET", "/v1/queues")).json().queues.find((x: { queue: string }) => x.queue === "api3");
    expect(q).toMatchObject({ paused: true, counts: { available: 1 } });
    await req("POST", "/v1/queues/api3/resume");
    q = (await req("GET", "/v1/queues")).json().queues.find((x: { queue: string }) => x.queue === "api3");
    expect(q.paused).toBe(false);
    await pool.query("UPDATE bb_jobs SET state = 'running', attempts = 1, lease_token = gen_random_uuid(), lease_expires_at = now() WHERE queue = 'api3'");
    await pool.query("UPDATE bb_jobs SET state = 'dead', lease_token = NULL, lease_expires_at = NULL, max_attempts = 1 WHERE queue = 'api3'");
    expect((await req("GET", "/v1/dead-letters?queue=api3")).json().jobs.length).toBe(1);
    expect((await req("POST", "/v1/dead-letters/requeue", { queue: "api3" })).json().requeued).toBe(1);
  });

  it("schedules: create, list, delete, validate", async () => {
    expect((await req("POST", "/v1/schedules", { name: "hourly", queue: "reports", kind: "r", cron: "0 * * * *" })).statusCode).toBe(201);
    expect((await req("POST", "/v1/schedules", { name: "bad", queue: "reports", kind: "r", cron: "99 * * * *" })).statusCode).toBe(400);
    expect((await req("GET", "/v1/schedules")).json().schedules.map((s: { name: string }) => s.name)).toEqual(["hourly"]);
    expect((await req("DELETE", "/v1/schedules/hourly")).statusCode).toBe(204);
    expect((await req("DELETE", "/v1/schedules/hourly")).statusCode).toBe(404);
  });
});

describe("webhooks API", () => {
  it("endpoint secret is shown once; non-http URLs are rejected", async () => {
    const r = await req("POST", "/v1/endpoints", { url: "https://example.com/hook", eventTypes: ["invoice.*"] });
    expect(r.statusCode).toBe(201);
    const secret = r.json().endpoint.secret;
    expect(secret).toMatch(/^whsec_/);
    expect((await req("GET", "/v1/endpoints")).body).not.toContain(secret);
    expect((await req("POST", "/v1/endpoints", { url: "file:///etc/passwd" })).statusCode).toBe(400);
    await req("POST", `/v1/endpoints/${r.json().endpoint.id}/disable`);
  });

  it("the demo receiver rejects unsigned and forged requests", async () => {
    await req("POST", "/v1/endpoints", { url: "http://127.0.0.1:1/demo/receiver/ok" });
    const body = JSON.stringify({ id: "evt_f", type: "x", created_at: "", data: null });
    const unsigned = await app.fastify.inject({ method: "POST", url: "/demo/receiver/ok", payload: body, headers: { "content-type": "application/json" } });
    expect(unsigned.statusCode).toBe(400);
    expect(unsigned.json().error).toBe("missing_signature");
    const forged = await app.fastify.inject({ method: "POST", url: "/demo/receiver/ok", payload: body, headers: signedHeaders("whsec_not_the_real_secret_at_all_000000", "evt_f", body, Math.floor(Date.now() / 1000)) });
    expect(forged.json().error).toBe("bad_signature");
  });

  it("end to end over real HTTP: emit → worker → signed delivery → demo receiver dedupes → replay is a duplicate", async () => {
    await app.fastify.listen({ port: 0, host: "127.0.0.1" });
    const port = (app.fastify.server.address() as { port: number }).port;
    await pool.query("UPDATE knock_endpoints SET enabled = false");
    const ep = (await req("POST", "/v1/endpoints", { url: `http://127.0.0.1:${port}/demo/receiver/flaky`, backoff: { kind: "fixed", baseMs: 50, capMs: 50, jitter: "none" } })).json().endpoint;
    const w = allWorker(pool);
    const ev = (await req("POST", "/v1/events", { type: "payment.succeeded", data: { amount: 1 } })).json().event;
    expect(ev.deliveries.length).toBe(1);
    const did = ev.deliveries[0];
    await until(async () => (await req("GET", `/v1/deliveries/${did}`)).json().delivery.state === "delivered");
    const d = (await req("GET", `/v1/deliveries/${did}`)).json().delivery;
    expect(d.attemptLog.map((a: { statusCode: number }) => a.statusCode)).toEqual([500, 500, 200]);
    expect(JSON.parse(d.attemptLog[2].response)).toEqual({ received: ev.id, duplicate: false });
    expect((await req("POST", `/v1/deliveries/${did}/replay`)).statusCode).toBe(202);
    await until(async () => (await req("GET", `/v1/deliveries/${did}`)).json().delivery.attemptLog.length === 4);
    await until(async () => (await req("GET", `/v1/deliveries/${did}`)).json().delivery.state === "delivered");
    const again = (await req("GET", `/v1/deliveries/${did}`)).json().delivery;
    expect(JSON.parse(again.attemptLog[3].response)).toEqual({ received: ev.id, duplicate: true });
    expect((await req("GET", `/v1/deliveries?endpoint=${ep.id}`)).json().deliveries.length).toBe(1);
    expect((await req("GET", `/v1/events/${ev.id}`)).json().event.deliveries[0].replays).toBe(1);
    await w.stop(2000);
  });
});

describe("workflows API", () => {
  it("lists definitions, starts a run, runs it to completion, shows steps", async () => {
    const defs = (await req("GET", "/v1/workflows")).json().workflows;
    expect(defs.map((d: { name: string }) => d.name)).toContain("nightly-report");
    const r = await req("POST", "/v1/workflows/nightly-report/runs", { input: { day: "2026-12-08" }, idempotencyKey: "day-1" });
    expect(r.statusCode).toBe(201);
    expect((await req("POST", "/v1/workflows/nightly-report/runs", { input: { day: "x" }, idempotencyKey: "day-1" })).statusCode).toBe(200);
    const w = allWorker(pool);
    const id = r.json().run.id;
    await until(async () => (await req("GET", `/v1/runs/${id}`)).json().run.state === "succeeded");
    await w.stop(2000);
    const run = (await req("GET", `/v1/runs/${id}`)).json().run;
    expect(run.steps.map((s: { step: string }) => s.step)).toEqual(["extract", "aggregate-refunds", "aggregate-revenue", "publish"]);
    expect(run.output.publish.day).toBe("2026-12-08");
    expect((await req("GET", "/v1/runs?state=succeeded")).json().runs.length).toBeGreaterThan(0);
    expect((await req("POST", "/v1/workflows/nope/runs", {})).statusCode).toBe(404);
    expect((await req("POST", `/v1/runs/${id}/retry`)).statusCode).toBe(409);
  });

  it("stats summarise everything", async () => {
    const s = (await req("GET", "/v1/stats")).json();
    expect(s).toHaveProperty("jobs.succeeded");
    expect(s).toHaveProperty("deliveries.delivered");
    expect(s.runs.succeeded).toBeGreaterThan(0);
  });
});
