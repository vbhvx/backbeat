import { timingSafeEqual, createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import fastifyStatic from "@fastify/static";
import Fastify, { type FastifyInstance, type FastifyRequest } from "fastify";
import { z, ZodError } from "zod";
import { getRun, GraphError, listRuns, runStats, type Cadence } from "@backbeat/cadence";
import {
  cancel,
  deleteSchedule,
  enqueue,
  getJob,
  InvalidState,
  JOB_STATES,
  listAttempts,
  listJobs,
  listSchedules,
  NotFound,
  queueStats,
  requeue,
  requeueDead,
  setQueuePaused,
  upsertSchedule,
  ValidationError,
  type Pool,
} from "@backbeat/core";
import {
  createDedupe,
  createEndpoint,
  deliveryStats,
  emit,
  getDelivery,
  getEvent,
  listDeliveries,
  listEndpoints,
  listEvents,
  replayDelivery,
  replayEvent,
  setEndpointEnabled,
  verifyWebhook,
} from "@backbeat/knock";

export type AppOptions = {
  pool: Pool;
  cadence: Cadence;
  /** Bearer token for /v1. null = open (local development only). */
  token: string | null;
  allowPrivateWebhooks?: boolean;
  /** Directory with the built web app (landing + console). */
  webRoot?: string | null;
  logger?: boolean;
  bodyLimit?: number;
};

export type App = { fastify: FastifyInstance };

declare module "fastify" {
  interface FastifyRequest {
    rawBody?: string;
  }
}

function sameToken(given: string, expected: string): boolean {
  // Hash both so the comparison is constant-time regardless of length.
  const a = createHash("sha256").update(given).digest();
  const b = createHash("sha256").update(expected).digest();
  return timingSafeEqual(a, b);
}

const id = z.string().min(1).max(100);
const backoff = z
  .object({ kind: z.enum(["exponential", "fixed"]).optional(), baseMs: z.number().int().min(0).max(86_400_000).optional(), capMs: z.number().int().min(0).max(86_400_000).optional(), jitter: z.enum(["none", "full", "equal"]).optional() })
  .strict();
const JobBody = z
  .object({
    queue: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,62}$/),
    kind: z.string().min(1).max(128),
    payload: z.unknown().optional(),
    priority: z.number().int().min(-1000).max(1000).optional(),
    runAt: z.iso.datetime({ offset: true }).optional(),
    delayMs: z.number().int().min(0).max(365 * 86_400_000).optional(),
    maxAttempts: z.number().int().min(1).max(100).optional(),
    backoff: backoff.optional(),
    visibilityMs: z.number().int().min(100).max(86_400_000).optional(),
    idempotencyKey: z.string().min(1).max(255).optional(),
  })
  .strict();
const ListJobs = z.object({ queue: z.string().max(64).optional(), state: z.enum(JOB_STATES as [string, ...string[]]).optional(), kind: z.string().max(128).optional(), limit: z.coerce.number().int().min(1).max(500).optional(), before: z.string().regex(/^\d{1,18}$/).optional() });
const ScheduleBody = z.object({ name: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,62}$/), queue: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,62}$/), kind: z.string().min(1).max(128), payload: z.unknown().optional(), cron: z.string().max(100).optional(), everyMs: z.number().int().min(1000).optional(), enabled: z.boolean().optional() }).strict();
const EndpointBody = z.object({ url: z.string().max(2048), eventTypes: z.array(z.string().max(101)).max(50).optional(), maxAttempts: z.number().int().min(1).max(50).optional(), timeoutMs: z.number().int().min(100).max(60_000).optional(), backoff: backoff.optional(), description: z.string().max(200).optional() }).strict();
const EventBody = z.object({ type: z.string().regex(/^[a-z0-9_.-]{1,100}$/), data: z.unknown(), id: z.string().regex(/^[A-Za-z0-9_-]{1,100}$/).optional() }).strict();
const DeliveryList = z.object({ state: z.enum(["pending", "delivering", "retrying", "delivered", "dead", "cancelled"]).optional(), endpoint: z.string().max(100).optional(), event: z.string().max(100).optional(), limit: z.coerce.number().int().min(1).max(500).optional() });
const RunBody = z.object({ input: z.unknown().optional(), idempotencyKey: z.string().min(1).max(255).optional() }).strict();
const RunList = z.object({ state: z.enum(["running", "succeeded", "failed", "cancelled"]).optional(), workflow: z.string().max(64).optional(), limit: z.coerce.number().int().min(1).max(500).optional() });

export async function buildApp(opts: AppOptions): Promise<App> {
  const { pool, cadence } = opts;
  const app = Fastify({
    logger: opts.logger ? { level: "info", redact: ["req.headers.authorization"] } : false,
    bodyLimit: opts.bodyLimit ?? 256 * 1024,
    genReqId: () => randomUUID(),
  });

  // Keep the raw body: webhook signatures are over exact bytes.
  app.addContentTypeParser("application/json", { parseAs: "string" }, (req, body, done) => {
    (req as FastifyRequest).rawBody = body as string;
    if (body === "") return done(null, undefined);
    try {
      done(null, JSON.parse(body as string));
    } catch {
      const e = new ValidationError("body is not valid JSON") as ValidationError & { statusCode: number };
      e.statusCode = 400;
      done(e, undefined);
    }
  });

  app.addHook("onSend", async (_req, reply) => {
    reply.header("x-content-type-options", "nosniff");
  });

  app.addHook("onRequest", async (req, reply) => {
    if (!req.url.startsWith("/v1/") || !opts.token) return;
    const h = req.headers.authorization ?? "";
    const given = h.startsWith("Bearer ") ? h.slice(7) : "";
    if (!given || !sameToken(given, opts.token)) {
      return reply.code(401).send({ error: { code: "UNAUTHORIZED", message: "missing or invalid bearer token", requestId: req.id } });
    }
  });

  app.setErrorHandler((err, req, reply) => {
    const e = err as Error & { statusCode?: number; code?: string };
    let status = 500;
    let code = "INTERNAL";
    let message = "internal error";
    if (e instanceof ZodError) {
      status = 400;
      code = "VALIDATION";
      message = e.issues.map((i) => `${i.path.join(".") || "body"}: ${i.message}`).join("; ");
    } else if (e instanceof ValidationError || e instanceof GraphError) {
      status = 400;
      code = "VALIDATION";
      message = e.message;
    } else if (e instanceof NotFound) {
      status = 404;
      code = "NOT_FOUND";
      message = e.message;
    } else if (e instanceof InvalidState) {
      status = 409;
      code = "INVALID_STATE";
      message = e.message;
    } else if (e.statusCode && e.statusCode < 500) {
      status = e.statusCode;
      code = status === 413 ? "PAYLOAD_TOO_LARGE" : status === 415 ? "UNSUPPORTED_MEDIA_TYPE" : "BAD_REQUEST";
      message = e.message;
    } else {
      req.log.error({ err: e }, "unhandled error");
    }
    void reply.code(status).send({ error: { code, message, requestId: req.id } });
  });

  const f = app;

  // ---------------------------------------------------------------- health
  f.get("/healthz", async () => ({ ok: true }));
  f.get("/readyz", async (_req, reply) => {
    try {
      await pool.query("SELECT 1");
      return { ok: true };
    } catch {
      return reply.code(503).send({ ok: false, error: "database unreachable" });
    }
  });

  // ---------------------------------------------------------------- jobs
  f.post("/v1/jobs", async (req, reply) => {
    const b = JobBody.parse(req.body ?? {});
    // The 201/200 is sent only after this INSERT has committed (INV-7).
    const job = await enqueue(pool, { ...b, runAt: b.runAt ? new Date(b.runAt) : undefined } as Parameters<typeof enqueue>[1]);
    return reply.code(job.created ? 201 : 200).send({ job });
  });
  f.get("/v1/jobs", async (req) => {
    const q = ListJobs.parse(req.query);
    return { jobs: await listJobs(pool, { queue: q.queue, state: q.state as never, kind: q.kind, limit: q.limit, beforeId: q.before }) };
  });
  f.get<{ Params: { id: string } }>("/v1/jobs/:id", async (req) => {
    const job = await getJob(pool, req.params.id);
    if (!job) throw new NotFound(`job ${req.params.id}`);
    return { job, attempts: await listAttempts(pool, job.id) };
  });
  f.post<{ Params: { id: string } }>("/v1/jobs/:id/requeue", async (req) => ({ job: await requeue(pool, req.params.id) }));
  f.post<{ Params: { id: string } }>("/v1/jobs/:id/cancel", async (req) => ({ job: await cancel(pool, req.params.id) }));

  // ---------------------------------------------------------------- queues and dead letters
  f.get("/v1/queues", async () => ({ queues: await queueStats(pool) }));
  f.post<{ Params: { name: string } }>("/v1/queues/:name/pause", async (req) => (await setQueuePaused(pool, req.params.name, true), { queue: req.params.name, paused: true }));
  f.post<{ Params: { name: string } }>("/v1/queues/:name/resume", async (req) => (await setQueuePaused(pool, req.params.name, false), { queue: req.params.name, paused: false }));
  f.get("/v1/dead-letters", async (req) => {
    const q = z.object({ queue: z.string().max(64).optional(), limit: z.coerce.number().int().min(1).max(500).optional() }).parse(req.query);
    return { jobs: await listJobs(pool, { queue: q.queue, state: "dead", limit: q.limit }) };
  });
  f.post("/v1/dead-letters/requeue", async (req) => {
    const b = z.object({ queue: z.string().regex(/^[a-z0-9][a-z0-9._-]{0,62}$/) }).strict().parse(req.body ?? {});
    return { requeued: await requeueDead(pool, b.queue) };
  });

  // ---------------------------------------------------------------- schedules
  f.get("/v1/schedules", async () => ({ schedules: await listSchedules(pool) }));
  f.post("/v1/schedules", async (req, reply) => reply.code(201).send({ schedule: await upsertSchedule(pool, ScheduleBody.parse(req.body ?? {})) }));
  f.delete<{ Params: { name: string } }>("/v1/schedules/:name", async (req, reply) => (await deleteSchedule(pool, req.params.name), reply.code(204).send()));

  // ---------------------------------------------------------------- webhooks (Knock)
  f.post("/v1/endpoints", async (req, reply) => {
    const b = EndpointBody.parse(req.body ?? {});
    const ep = await createEndpoint(pool, { ...b, allowPrivate: opts.allowPrivateWebhooks ?? true });
    return reply.code(201).send({ endpoint: ep, note: "store the secret now; it is not shown again" });
  });
  f.get("/v1/endpoints", async () => ({ endpoints: await listEndpoints(pool) }));
  f.post<{ Params: { id: string } }>("/v1/endpoints/:id/disable", async (req) => (await setEndpointEnabled(pool, id.parse(req.params.id), false), { enabled: false }));
  f.post<{ Params: { id: string } }>("/v1/endpoints/:id/enable", async (req) => (await setEndpointEnabled(pool, id.parse(req.params.id), true), { enabled: true }));
  f.post("/v1/events", async (req, reply) => {
    const b = EventBody.parse(req.body ?? {});
    const ev = await emit(pool, b);
    return reply.code(ev.created ? 201 : 200).send({ event: ev });
  });
  f.get("/v1/events", async (req) => ({ events: await listEvents(pool, z.coerce.number().int().min(1).max(500).optional().parse((req.query as { limit?: string }).limit) ?? 50) }));
  f.get<{ Params: { id: string } }>("/v1/events/:id", async (req) => {
    const ev = await getEvent(pool, req.params.id);
    if (!ev) throw new NotFound(`event ${req.params.id}`);
    return { event: ev };
  });
  f.post<{ Params: { id: string } }>("/v1/events/:id/replay", async (req) => replayEvent(pool, req.params.id));
  f.get("/v1/deliveries", async (req) => {
    const q = DeliveryList.parse(req.query);
    return { deliveries: await listDeliveries(pool, { state: q.state, endpointId: q.endpoint, eventId: q.event, limit: q.limit }) };
  });
  f.get<{ Params: { id: string } }>("/v1/deliveries/:id", async (req) => {
    const d = await getDelivery(pool, req.params.id);
    if (!d) throw new NotFound(`delivery ${req.params.id}`);
    return { delivery: d };
  });
  f.post<{ Params: { id: string } }>("/v1/deliveries/:id/replay", async (req, reply) => reply.code(202).send(await replayDelivery(pool, req.params.id)));

  // ---------------------------------------------------------------- workflows (Cadence)
  f.get("/v1/workflows", async () => ({
    workflows: [...cadence.workflows.values()].map((w) => ({ name: w.name, description: w.description ?? null, steps: w.order.map((s) => ({ step: s, deps: w.graph[s] })) })),
  }));
  f.post<{ Params: { name: string } }>("/v1/workflows/:name/runs", async (req, reply) => {
    const b = RunBody.parse(req.body ?? {});
    const run = await cadence.start(req.params.name, b.input ?? null, { idempotencyKey: b.idempotencyKey });
    return reply.code(run.created ? 201 : 200).send({ run });
  });
  f.get("/v1/runs", async (req) => {
    const q = RunList.parse(req.query);
    return { runs: await listRuns(pool, q) };
  });
  f.get<{ Params: { id: string } }>("/v1/runs/:id", async (req) => {
    const run = await getRun(pool, req.params.id);
    if (!run) throw new NotFound(`run ${req.params.id}`);
    return { run };
  });
  f.post<{ Params: { id: string } }>("/v1/runs/:id/retry", async (req) => ({ run: await cadence.retryRun(req.params.id) }));
  f.post<{ Params: { id: string } }>("/v1/runs/:id/cancel", async (req) => ({ run: await cadence.cancelRun(req.params.id) }));

  // ---------------------------------------------------------------- stats
  f.get("/v1/stats", async () => {
    const [queues, deliveries, runs] = await Promise.all([queueStats(pool), deliveryStats(pool), runStats(pool)]);
    const total = (k: "available" | "running" | "succeeded" | "dead" | "cancelled") => queues.reduce((n, q) => n + q.counts[k], 0);
    return {
      jobs: { available: total("available"), running: total("running"), succeeded: total("succeeded"), dead: total("dead"), cancelled: total("cancelled"), succeededLastMinute: queues.reduce((n, q) => n + q.succeededLastMinute, 0) },
      queues,
      deliveries,
      runs,
      serverTime: new Date().toISOString(),
    };
  });

  // ---------------------------------------------------------------- demo receiver
  // A webhook receiver built the way receivers should be: verify the raw body, then dedupe on the
  // event id inside the effect's transaction. Modes simulate receiver behaviour for the demo/drills.
  // One inbox per receiver: each mode stands for a different merchant system.
  const dedupers = new Map<string, ReturnType<typeof createDedupe>>();
  const flakyCount = new Map<string, number>();
  f.post<{ Params: { mode: string } }>("/demo/receiver/:mode", async (req, reply) => {
    const mode = req.params.mode;
    if (!["ok", "slow", "flaky", "down"].includes(mode)) return reply.code(404).send({ error: "unknown receiver mode" });
    const secrets = (await pool.query("SELECT secret FROM knock_endpoints WHERE url LIKE '%/demo/receiver/' || $1", [mode])).rows.map((r) => r.secret as string);
    if (secrets.length === 0) return reply.code(404).send({ error: "no endpoint registered for this receiver" });
    const v = verifyWebhook({ secret: secrets, rawBody: req.rawBody ?? "", headers: req.headers as Record<string, string> });
    if (!v.ok) return reply.code(400).send({ error: v.reason });
    if (mode === "down") return reply.code(503).send({ error: "receiver is down (simulated)" });
    if (mode === "slow") await new Promise((r) => setTimeout(r, 3000));
    if (mode === "flaky") {
      const n = (flakyCount.get(v.eventId) ?? 0) + 1;
      flakyCount.set(v.eventId, n);
      if (n < 3) return reply.code(500).send({ error: `simulated failure ${n} of 2` });
    }
    if (!dedupers.has(mode)) dedupers.set(mode, createDedupe(pool, `demo-receiver:${mode}`));
    const r = await dedupers.get(mode)!.process(v.eventId, async () => undefined);
    return reply.code(200).send({ received: v.eventId, duplicate: r.duplicate });
  });

  // ---------------------------------------------------------------- web (landing + console)
  if (opts.webRoot && existsSync(opts.webRoot)) {
    await app.register(fastifyStatic, { root: opts.webRoot, index: ["index.html"], wildcard: true });
    f.get("/console", async (_req, reply) => reply.sendFile("console.html"));
  }

  await app.ready();
  return { fastify: app };
}
