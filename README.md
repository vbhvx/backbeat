# Backbeat: reliable delivery on Postgres (P5)

![TypeScript](https://img.shields.io/badge/TypeScript-strict-3178c6)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-336791)
![Tests](https://img.shields.io/badge/tests-134%20passing-2e7d32)
![Status](https://img.shields.io/badge/status-portfolio%20project-b7791f)

> **Portfolio project, not production-hardened.** Everything here runs on one local Postgres. The numbers
> below were measured on one laptop, and the setup is stated next to each.

Backbeat is programme **P5** from `Project_Idea_List.md`: background jobs, signed webhooks and multi-step
workflows that keep all their state in the Postgres you already run. The programme guardrail is
**failure drills for every module**: each module has a script that kills its processes (or Postgres) under
load and then checks the invariants in SQL.

| Module | Name | Status | Where |
|---|---|---|---|
| 15 | **Backbeat**: job system | Built | `packages/core` |
| 16 | **Knock**: webhook delivery | Built | `packages/knock` |
| 20 | **Cadence**: workflow engine | Built | `packages/cadence` |
| 25.3 | **Riff**: partitioned-log message broker | Built (library and tests; no drill, console or HTTP API) | `packages/riff`, `docs/RIFF.md` |
| 25.4 | **Railyard**: distributed task scheduler | Built (library and tests; no drill, console or HTTP API) | `packages/railyard`, `docs/RAILYARD.md` |

Design documents: [`docs/BLUEPRINT.md`](docs/BLUEPRINT.md) (requirements, 22 invariants, architecture, data
model, failure cases, and a traceability table from each invariant to the test that proves it),
[`docs/api.md`](docs/api.md) (HTTP reference and the webhook contract) and
[`docs/STRUCTURE.md`](docs/STRUCTURE.md) (App Structure Standard, archetype B+D).

## What is in the box

| | |
|---|---|
| **`@backbeat/core`** | Job queue: `FOR UPDATE SKIP LOCKED` claims, leases with fencing tokens, heartbeats, handler timeouts, exponential backoff with jitter, dead letters, requeue, cancel, pause, cron and interval schedules, a lease reaper, a database-enforced state machine, and a worker runtime. Depends only on `pg`. |
| **`@backbeat/knock`** | Webhooks: endpoints with event filters, transactional `emit` (an outbox in your own transaction), HMAC-SHA256 signed delivery on Backbeat, retries, dead letters, replay of a delivery, an event or every dead delivery. A receiver kit: `verifyWebhook` and `createDedupe`. |
| **`@backbeat/cadence`** | Workflows: DAG validation, runs and steps persisted in Postgres, per-step retry policies, atomic fan-out, crash recovery, a reconciler, retry and cancel of runs. |
| **`apps/platform`** | HTTP API (`/v1`, Fastify + zod, bearer token), the worker process, a demo signed-webhook receiver, `npm run demo`, migrations. |
| **`apps/web`** | The operator console (`/console`): queues, jobs, dead letters, webhook deliveries with attempt logs, workflow runs as a step graph. The landing page is at `/`. |
| **`scripts/drills`** | Five failure drills: `npm run drill:*`. |
| **`bench`** | `npm run bench`: throughput and latency, written to `bench/results/bench.json`. |

## Quick start

Requirements: Node ≥ 20 (tested on 26) and Postgres 16 (Homebrew paths by default).

```bash
npm install
eval "$(bash scripts/pg-local.sh start)"   # throwaway Postgres on port 55501, unix socket in a mktemp dir
npm run build
BACKBEAT_TOKEN=dev npm run api              # http://127.0.0.1:8080  (PORT, HOST)
npm run worker                              # in another terminal; run as many as you like
PUBLIC_URL=http://127.0.0.1:8080 npm run demo   # seeds queues, schedules, endpoints, events, runs
open http://127.0.0.1:8080/console          # paste "dev" as the operator token
bash scripts/pg-local.sh stop
```

```bash
T=dev; B=http://127.0.0.1:8080/v1; H=(-H "authorization: Bearer $T" -H 'content-type: application/json')
curl -s $B/jobs "${H[@]}" -d '{"queue":"emails","kind":"receipt","payload":{"to":"a@example.test"},"idempotencyKey":"order-42"}'
curl -s $B/jobs "${H[@]}" -d '{"queue":"emails","kind":"receipt","idempotencyKey":"order-42"}'   # 200, same job
curl -s $B/endpoints "${H[@]}" -d '{"url":"http://127.0.0.1:8080/demo/receiver/ok"}'           # secret shown once
curl -s $B/events "${H[@]}" -d '{"type":"payment.succeeded","data":{"amount":1250}}'
curl -s $B/workflows/order-fulfilment/runs "${H[@]}" -d '{"input":{"order":"ord_1","amount":4200}}'
```

## Design choices, and why

- **Postgres as the queue.**
  - Enqueue can join the producer's own transaction, so "data written" and "job written" can never split. The same property makes Knock's `emit` a transactional outbox (INV-14) with no extra machinery.
  - It is one store to back up, monitor and reason about. Postgres 16 handled about 12.5k claim+complete per second on a laptop (below), which is enough for this programme.
  - Rejected: Redis/BullMQ (a second store with no shared transaction), and RabbitMQ or Kafka (a broker to run, and you still need an outbox).
- **Leases with fencing tokens, not held locks.**
  - A claim is one statement: `SELECT … FOR UPDATE SKIP LOCKED` → `UPDATE … SET state='running', lease_token=gen_random_uuid(), attempts=attempts+1` → insert an attempt row.
  - No transaction stays open while the handler runs, so a long job does not pin a connection.
  - Every write a worker makes is conditioned on its token, so a worker that stalled past its lease (GC pause, network partition) is refused, not believed (INV-2).
  - Rejected: advisory locks. They vanish silently with the session, leave no audit trail, and cannot fence a worker that reconnects.
- **The attempt is counted at claim time,** so a job that kills its worker each time still reaches the dead-letter queue (INV-5).
- **One state machine.** A Knock delivery's state and a Cadence step's run state are derived from their current job. A database trigger enforces the job transitions (INV-8).
- **Cadence fan-out happens inside the job's completion transaction, under the run's row lock.** Without the lock, two parallel steps that finish together can each conclude that their shared dependent is not ready yet. The 60-run diamond test exercises exactly that.
- **Polling instead of LISTEN/NOTIFY.** Polling has to exist anyway: a missed notification must never lose work. The cost is pickup latency of about half the poll interval (measured below). NOTIFY would be a latency optimisation layered on top.
- **The database clock (`now()`)** decides leases, run times and schedules, so workers on skewed machines agree.
- **Stack as in the sibling repos** (49 Counterpoint): TypeScript npm workspaces, Fastify, zod, raw parameterised SQL (the locking clauses are the point, so no ORM hides them), vitest and fast-check against a real Postgres. Fellow's (7) transactional outbox shaped Knock's `emit`.

## Tests

```bash
export TEST_DATABASE_URL=...   # a throwaway database: every suite wipes it
npm test                       # 134 tests in 18 files
npm run typecheck && npm run build
```

| Package | Files | Tests | What they cover |
|---|---|---|---|
| core | 10 | 77 | Single holder (2,000 jobs × 16 claimers; fast-check interleavings of claim/complete/fail/expire/reap), fencing, lease expiry → redelivery, retry schedule (exact and property), dead letters, idempotent enqueue (50 parallel duplicates), the 20-pair state machine, schedules (10 concurrent schedulers), the worker runtime (crash, timeout, heartbeat, 4 workers × 600 jobs with a "holders" primary key that fails on any overlap), and regressions |
| knock | 4 | 32 | Signatures (forged, tampered, re-timestamped, stale, future, malformed, event-id mismatch, rotation; two fast-check properties), outbox atomicity, delivery to a real HTTP receiver (failing, down, slow, 3xx/4xx, crash mid-request), replay, idempotent consumer (30 concurrent duplicates, lost acks end to end) |
| cadence | 3 | 14 | DAG validation (property tests), dependency order, 60 concurrent diamond runs, retries, failure → retryRun, operator requeue, crash mid-step recovery, stale-worker fencing through the hook, reconciler repair |
| platform | 1 | 11 | The HTTP API end to end, including auth, validation, 404/409/413 and a real signed delivery to the demo receiver |

Every invariant (INV-1 to INV-22) is mapped to its tests in [`docs/BLUEPRINT.md` §11](docs/BLUEPRINT.md#11-test-and-verify).
These are the ones the brief named:

| Guarantee | Test |
|---|---|
| Exactly one worker holds a job at a time | `core/test/claim.test.ts`, `core/test/worker.test.ts` "no two handlers ever run the same job at once" |
| At-least-once delivery | `core/test/lease.test.ts`, `core/test/worker.test.ts` (crash, chaos property), `knock/test/deliver.test.ts` "a worker crash mid-request redelivers" |
| Retry and backoff schedules | `core/test/backoff.test.ts`, `core/test/retry.test.ts` |
| Dead-lettering after the limit | `core/test/retry.test.ts`, `core/test/lease.test.ts` "lease expiry counts as an attempt", `knock/test/deliver.test.ts` |
| Webhook signatures, stale and forged | `knock/test/signature.test.ts`, `platform/test/api.test.ts` |
| Idempotent consumer dedupe | `knock/test/dedupe.test.ts` |
| Workflow recovery after a crash mid-step | `cadence/test/recovery.test.ts` |

## Failure drills

Each drill wipes `DRILL_DATABASE_URL`, starts real API and worker processes (`node --import tsx`), injects
the failure, waits for everything to drain, checks the invariants in SQL, prints a summary and saves it to
`bench/results/drill-<name>.json`. A drill exits non-zero if any check fails.

```bash
eval "$(bash scripts/pg-local.sh start)"   # also exports DRILL_PGDATA and DRILL_PG_OPTS for the restart drill
npm run drill:all                          # or one of the five below
```

Results from the recorded run (2026-12-09, same machine as the benchmarks):

| Drill | What it does | Result |
|---|---|---|
| `drill:worker-kill` | 4 worker processes × 8 slots; 3,000 jobs; one worker is SIGKILLed and replaced every 700 ms, 10 times | **Passed.** 3,000/3,000 succeeded, 0 dead. 80 jobs were in flight on killed workers; all 80 ran again, and every extra run matches an expired lease. No job completed twice; no attempts overlapped. A crashed attempt was reaped 2.0 s after it started (the 2 s visibility timeout). The reaped job then waited a median 4.3 s behind older due work. |
| `drill:api-kill` | 16 clients POST jobs and events, retrying the same idempotency key or event id until 2xx; the API is SIGKILLed and restarted 6 times | **Passed.** 142,246 requests acknowledged, all found in the database, 0 duplicate jobs. 252 requests were cut off mid-flight; **44 of them had committed but lost their reply**, and the retry returned the original job (200). Every event has exactly one delivery and one delivery job. The API restarted in about 210 ms. |
| `drill:pg-restart` | API + 3 workers + 8 clients (jobs, webhooks to the demo receiver, workflows); `pg_ctl stop -m immediate` (crash, WAL recovery), down 3 s, start, twice | **Passed.** No process died. 5,257 jobs, 616 deliveries and 248 workflow runs all finished, and the receiver processed each event once. The first job after a restart ran 1.2 s and 1.8 s after Postgres was back. The processes logged 447 connection errors and retried through them. Before the final run I also ran it 5 times with 3 restarts each (15 crashes); all passed. |
| `drill:webhook` | 200 events to 4 real receivers: **slow** (0–2.5 s, 1 s timeout), **flaky** (50% 500s, 20% process-then-500), **outage** (refuses connections for 8 s), **dead** (always 503, 3 attempts, then fixed and replayed through the API); one delivery worker SIGKILLed | **Passed.** Every receiver applied all 200 events exactly once, and every request verified (0 rejected). slow: 250 timeouts. flaky: 630 requests for 200 events, with the duplicates absorbed by dedupe. outage: 1,236 refused connections, then it caught up. dead: 200/200 dead after exactly 3 attempts, then 200/200 delivered by replay. |
| `drill:workflow` | 150 runs of a → b → c (300 ms steps) on 3 workers; one SIGKILLed and replaced every 800 ms, 10 times | **Passed.** 150/150 runs succeeded, and 450 steps stored exactly one output each. 53 steps ran more than once, every time after their worker died. No step started before its dependency succeeded; no job completed twice. |

**What the drills found** (both fixed in core, each with a regression test in `packages/core/test/resilience.test.ts`):
1. **DDL deadlock** (`drill:worker-kill`). A worker joining a running fleet re-ran the "idempotent" schema (`CREATE OR REPLACE FUNCTION`, `DROP/CREATE TRIGGER`). Its ACCESS EXCLUSIVE lock deadlocked with live claims. Applied scripts are now recorded by hash and skipped.
2. **Crash on a Postgres restart** (`drill:pg-restart`, intermittent). `pg` emits `error` on clients that are checked out mid-transaction, and with no listener that killed the process. Every client now gets a listener at connect, and broken clients are destroyed on release.

One recorded `drill:all` run reported a false failure: my check expected exactly 600 requests at the dead receiver and saw 599. One attempt was in flight on the worker the drill kills. That attempt counts toward the limit (attempts are counted at claim) but never reached the receiver. The check now asserts "never more than 3 per event", and the rerun above passed.

## Performance

`BENCH_DATABASE_URL=... npm run bench` writes [`bench/results/bench.json`](bench/results/bench.json).

**Setup:**
- Apple M5 (10 cores), 16 GB, macOS.
- Node 26.12.
- PostgreSQL 16.15 on the same machine over a unix socket: `fsync=on`, `synchronous_commit=on`, `wal_sync_method=open_datasync` (the macOS default, which does not force a full flush to the platter as `F_FULLFSYNC` would, so commits are cheaper than on a Linux server with a real disk flush), `shared_buffers=128MB`.
- The workers run inside the benchmark process; the handlers are no-ops unless stated.

| What | Result |
|---|---|
| Enqueue, single row, 16 concurrent | **26,840 jobs/s**, p50 0.5 ms, p99 1.4 ms |
| Enqueue, `enqueueMany` batches of 1,000 | **127,628 jobs/s** |
| Claim + complete, 1 worker × 32 slots | 2,194 jobs/s (2,404 with `minClaim: 16`) |
| Claim + complete, 4 workers × 32 slots | 6,414 jobs/s (5,895 with `minClaim: 16`) |
| Claim + complete, 4 workers × 64 slots, `minClaim: 32` | **12,538 jobs/s** |
| Raw loop: claim 100, complete in parallel | 12,449 jobs/s |
| Enqueue → start at 200 jobs/s, poll 50 ms | p50 **23.7 ms**, p95 48.1 ms, p99 50.5 ms |
| Enqueue → start at 200 jobs/s, poll 200 ms | p50 100.1 ms, p95 189.9 ms, p99 198.5 ms |
| `POST /v1/jobs` over HTTP, 1 client | 4,886 req/s, p50 0.2 ms, p99 0.7 ms |
| `POST /v1/jobs`, 16 clients | **12,709 req/s**, p50 1.1 ms, p99 2.9 ms |
| `POST /v1/jobs`, 64 clients | 12,326 req/s, p50 4.7 ms, p99 12.6 ms |
| Knock: 5,000 signed deliveries to a local receiver, 64 slots | **8,095 deliveries/s**; HTTP attempt p50 1 ms, p99 17 ms |
| Cadence: 1,000 four-step diamond runs, 32 slots | 1,377 runs/s (5,508 steps/s) |

How to read these:
- **Throughput follows the number of in-flight completions.** Each completion is one fenced round trip, so a single worker with 32 slots is bound by round trips (about 2.2k/s), and more slots or workers scale it.
- **`minClaim` made no measurable difference here.** It is an opt-in that batches claims. With no-op handlers the claim was not the bottleneck; the difference is within run-to-run noise.
- **Pickup latency is about half the poll interval.** That is the price of polling (see the design choices above).
- The Cadence run latency (p50 558 ms) is for 1,000 runs started at once, so it measures draining a backlog, not one run alone.
- These numbers are from one machine. Nothing here claims production capacity.

## Console and landing page

- `/console` is the operator console (React + Vite, built into `apps/web/dist` and served by the API). It shows:
  - an overview with lag and dead letters, and queues with pause and resume;
  - jobs with filters and a detail page with every attempt;
  - dead letters with requeue and cancel;
  - webhook endpoints and deliveries with the full attempt log and replay;
  - workflow definitions and runs drawn as a step graph, with retry and cancel.
- `/` is the landing page, built with the `design-taste-frontend` skill. The skill's gate ended `GATE: OPEN` with 5 findings after its three rounds; I fixed the panel spill afterwards, and the rest is listed under limits.

Screenshots are in [`docs/screenshots/`](docs/screenshots/): the console overview, webhooks, delivery, job, run and failed-run pages at 1440 wide, the overview at 390, and the landing page at 1440 and 390.

## Configuration

| Variable | Used by | Meaning |
|---|---|---|
| `DATABASE_URL` | API, worker, demo | Postgres connection |
| `BACKBEAT_TOKEN` | API | Bearer token for `/v1`. Unset means open, for local development only. |
| `PORT`, `HOST` | API | default `8080`, `127.0.0.1` |
| `KNOCK_ALLOW_PRIVATE` | API | `0` blocks endpoint URLs on loopback, private and link-local hosts. Default allows them, because the demo receiver is local. |
| `WEB_ROOT` | API | the built web app (default `apps/web/dist`) |
| `WORKER_QUEUES` | worker | a comma list (default: all). The queues are `emails`, `reports`, `flaky`, `drill`, `knock.deliver` and `cadence.step`. |
| `POLL_MS`, `REAP_MS`, `KNOCK_CONCURRENCY`, `CADENCE_CONCURRENCY`, `DRILL_CONCURRENCY`, `PG_POOL`, `STOP_TIMEOUT_MS`, `LOG_LEVEL` | worker | tuning |
| `TEST_DATABASE_URL`, `BENCH_DATABASE_URL`, `DRILL_DATABASE_URL` | tests, bench, drills | throwaway databases; each is wiped |
| `DRILL_PGDATA`, `DRILL_PG_OPTS`, `PG_BIN` | `drill:pg-restart` | the server the drill stops and starts |

## Runbook

- **Dead letters growing.** Open `/console#/dead-letters` and read `last_error` and the attempts. Fix the cause, then requeue one job (`POST /v1/jobs/:id/requeue`) or a whole queue (`POST /v1/dead-letters/requeue`). Requeue gives a fresh attempt budget; the attempt history is kept.
- **A receiver was down.** Its deliveries are `retrying` or `dead`. Once it is back, replay: `POST /v1/deliveries/:id/replay` or `POST /v1/events/:id/replay`, or `replayDead(pool, endpointId)` from code. Event ids and bodies are unchanged, so receivers that dedupe are safe.
- **A workflow run failed.** `POST /v1/runs/:id/retry` requeues the dead steps; the steps that succeeded are not re-run.
- **A queue is lagging.** The console overview shows the oldest due job. Add worker processes, raise the queue's concurrency, or pause a noisy queue.
- **A worker died.** Do nothing: its leases expire after `visibilityMs` and the reaper in any other worker returns the jobs.
- **Postgres restarted.** Do nothing: processes reconnect (`drill:pg-restart`).
- **A deploy.** Send SIGTERM to the workers. They stop claiming and finish in-flight jobs (up to `STOP_TIMEOUT_MS`). Anything still running after that is redelivered.

## Data lifecycle

- Jobs and their attempts stay until `prune(db, olderThanMs)` deletes finished (succeeded or cancelled) jobs. Prune skips `knock.deliver` and `cadence.step`, which deliveries and steps reference.
- Dead jobs stay until they are requeued or cancelled.
- Webhook events and attempts are immutable (triggers enforce it) and are kept so replay works.
- Endpoint secrets are stored in plaintext, because signing needs them; see limits.
- No personal data is required by any table. Payload retention is the producer's policy.

## Status and limits

- **Portfolio project, local only.** Nothing is deployed. There is one operator token, not users, tenancy or scoped API keys; P6 (10 Credence, 14 Portico) is meant to sit in front.
- **At-least-once, not exactly-once.** Handlers and workflow steps can run more than once after a crash; the drills count these runs. Make side effects idempotent, for example with `ctx.idempotencyKey` or Knock's `createDedupe`. A zombie worker whose lease expired may still be running its handler until its next heartbeat aborts it. Fencing stops its result from being applied, but not side effects it causes outside Postgres.
- **Ordering is best-effort FIFO** by priority and then `run_at`. There is no per-key ordering. A retried job re-enters by its new `run_at` (the drill shows reaped jobs waiting behind older work).
- **Polling latency:** about half of `POLL_MS`. There is no LISTEN/NOTIFY wake-up.
- **Webhook security:**
  - Secrets are stored in plaintext, and there is no rotation API (verification accepts several secrets, so rotation is prepared).
  - The SSRF guard checks literal hosts only. There is no DNS-rebinding protection, and the default allows private hosts for the demo.
  - There is no per-endpoint rate limit or circuit breaker; a dead endpoint costs its retries.
- **Scale:** a single Postgres. The `bb_jobs` table is not partitioned, and dead or old rows need `prune`. Throughput beyond the measured numbers is not claimed.
- **Observability:** JSON logs and `/v1/stats` only. There are no Prometheus metrics or tracing.
- **The demo receiver's `flaky` mode** keeps its failure counter in memory (per API process).
- **Landing page gate** (`design-taste-frontend`). It ended `GATE: OPEN` after its three rounds. Still open:
  - section gaps are uneven around the full-bleed statement and between the dark band and the footer;
  - the dark numbers band is 2.06 screens tall at 390 wide (the limit is 2);
  - the flush and spill findings on the terminal panel, which I fixed after the last round but did not re-gate.

  Two waivers are recorded in `apps/web/.taste-skill/waivers.json`: the kit diagram's in-view pulse, and a footer-logo position I measured on the margin. The gate's consistency pass could not walk 390 wide in headless Chrome. The hero uses a CSS wash instead of the dealt WebGL ground; on the sibling repo the checker's headless Chrome crashed on live WebGL.

## What is not built

- **Riff and Railyard are libraries only** (modules 25.3 and 25.4). They have unit, concurrency and crash-simulation tests against Postgres, but no failure drill script, no HTTP routes and no console screen. Riff has no replication, retention or long-poll; Railyard's coordination state lives in one Postgres, with no sharding across databases or machine-aware placement. Limits are listed in `docs/RIFF.md` and `docs/RAILYARD.md` section 6.
- Also not built:
  - LISTEN/NOTIFY wake-ups;
  - Prometheus metrics;
  - multi-tenant API keys;
  - endpoint secret rotation via the API;
  - per-key ordering;
  - a hosted demo.

## Repository layout

```
packages/core      Backbeat: schema.sql, jobs.ts, worker.ts, schedules.ts, backoff.ts, cron.ts
packages/knock     Knock: schema.sql, inbox.sql, signature.ts, knock.ts
packages/cadence   Cadence: schema.sql, graph.ts, cadence.ts
apps/platform      api.ts, worker.ts, http/app.ts, demo/ (handlers, workflows, seed), db.ts
apps/web           console (src/), landing (index.html, public/assets: the kit files it uses)
scripts/drills     worker-kill, api-kill, pg-restart, webhook, workflow-kill
bench              bench.ts, results/
docs               BLUEPRINT.md, STRUCTURE.md, api.md, screenshots/
```

MIT licence.
