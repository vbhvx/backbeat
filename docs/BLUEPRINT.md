# Backbeat (P5 Reliable delivery platform): Engineering Blueprint

> One Postgres-backed platform for work that must not get lost: a job queue (Backbeat), signed webhook delivery (Knock) and a workflow engine (Cadence), each proven by tests and by scripted failure drills.

| Field | Value |
|---|---|
| **Status** | In progress (modules 15, 16, 20 built; 21 and 26 not started, see section 10) |
| **Archetype** | B developer platform with a console, plus D (the three libraries are the core) |
| **Programme** | P5 (modules: 15 Backbeat, 16 Knock, 20 Cadence; later 21 Railyard, 26 Riff) |
| **Related files** | `docs/STRUCTURE.md`, `README.md` (measured numbers and drill results), `05-Mini-Payments-Rail.md` (the capstone that consumes Knock) |
| **Safety boundary** | Portfolio project on a local Postgres. No real customer data. Webhook targets are whatever the operator registers, so the server must not be exposed publicly without the SSRF limits in section 9. |

Stages 1 to 9 were written before any code. Stage 10 records what was built and in which order; stage 11 is the traceability table that maps every invariant to the test that proves it.

---

## 1. Understand the problem
- **Users:**
  (a) backend developers who need background jobs, retries and schedules without running a separate broker;
  (b) developers who must send webhooks that receivers can trust, such as the Mini Payments Rail (capstone J) notifying merchants;
  (c) developers chaining several jobs into a workflow that must survive a crash;
  (d) the operator on call, who needs to see stuck, failing and dead work and push it again;
  (e) me, proving the guarantees under crashes rather than just claiming them.
- **Problems, in their words:**
  "A deploy killed the worker and the job silently vanished."
  "Two workers sent the same email."
  "The retry storm took the provider down."
  "We can't tell which webhooks the merchant missed or replay them."
  "Someone forged a webhook to our endpoint."
  "The process died halfway through a five-step workflow and nobody knows which steps ran."
- **Use cases:**
  1. Enqueue a job (now, delayed or recurring) and have exactly one worker at a time run it, with retries and a dead-letter queue.
  2. Emit an event inside your own database transaction and have it delivered to every subscribed endpoint, signed, at least once, with replay.
  3. Verify an incoming webhook (signature, freshness) and process each event id once.
  4. Start a workflow of dependent steps; it finishes even if workers crash mid-step.
  5. Inspect queues, jobs, dead letters, deliveries and workflow runs in a console, then retry, replay or cancel.
- **Constraints:** one developer; Postgres 16 as the only stateful dependency (no Redis, no broker); TypeScript on Node; must run on a laptop; the numbers we publish are what we measured on that laptop.
- **Non-goals:** exactly-once execution of arbitrary side effects (impossible without the receiver's help; we give at-least-once plus dedupe tools); multi-region; cross-database transactions; a general cron replacement with seconds precision; multi-tenant billing; a hosted SaaS. Railyard (21, multi-machine orchestration) and Riff (26, partitioned log broker) are later modules.

## 2. Define requirements
**Functional**
- FR-1 Enqueue jobs to named queues with payload, priority, delay (`runAt`), max attempts, backoff policy and an optional idempotency key.
- FR-2 Workers claim jobs with a lease (visibility timeout), heartbeat to extend it, and complete or fail them. Many workers in many processes may run against one database.
- FR-3 Failed jobs retry on an exponential backoff schedule with jitter; after the attempt limit they move to the dead-letter state, keeping the error history.
- FR-4 Operators can list, inspect, requeue (dead → available), cancel and pause queues.
- FR-5 Recurring schedules (5-field cron or fixed interval) create one job per fire time.
- FR-6 Knock: register endpoints (URL, secret, subscribed event types), emit events transactionally, deliver them signed with HMAC-SHA256, retry with backoff, dead-letter, and replay a delivery or an event.
- FR-7 Knock receiver kit: `verifyWebhook` (signature + timestamp tolerance) and an idempotent-consumer helper keyed by `event_id`.
- FR-8 Cadence: define workflows as DAGs of named steps with dependencies; start runs with input; each step receives its dependencies' outputs; per-step retry policy; runs recover after crashes; operators can retry a failed run.
- FR-9 HTTP API (`/v1`) for all of the above and a console UI showing queues, jobs, dead letters, webhook deliveries and workflow runs.
- FR-10 Failure drills, one script each: worker kill -9 mid-job, API kill -9 mid-request, Postgres restart, slow/failing webhook receiver, worker kill -9 mid-workflow-step.

**Non-functional**
- NFR-1 Correctness under concurrency and crashes takes priority over throughput (section 3 invariants).
- NFR-2 Measured throughput and latency are published with the setup (hardware, Postgres config, worker count). Target, not promise: ≥ 1,000 jobs/s claim+complete on a laptop with batching.
- NFR-3 Recovery is automatic: a crashed worker's jobs are redelivered within `visibilityTimeout + reaper interval`; a restarted Postgres is reconnected without operator action.
- NFR-4 Security: constant-time signature and token comparison; webhook secrets ≥ 32 bytes of randomness; API bearer token; no secrets in logs.
- NFR-5 Observability: structured JSON logs with job, delivery and run ids; `/v1/stats` with counts by state and lag; every attempt kept in an attempts table.
- NFR-6 Accessibility of the console: keyboard navigable, readable contrast, works at phone width.

**Acceptance criteria (one per requirement)**
- FR-1: enqueue returns the job; same idempotency key returns the same id and creates no second row.
- FR-2: with 16 concurrent claimers over 2,000 jobs, every job is claimed exactly once and completed once.
- FR-3: a job that always fails is attempted exactly `maxAttempts` times with gaps matching the policy, then is `dead`.
- FR-4: requeueing a dead job makes it run again; cancelled jobs never run; a paused queue's jobs are not claimed.
- FR-5: two schedulers ticking the same schedule create one job per fire time.
- FR-6: a receiver that fails the first N attempts gets the event on attempt N+1 with the same `event_id` and a valid signature; an endpoint that is always down ends `dead`; replay delivers again with the same `event_id`.
- FR-7: forged, tampered, stale and future-dated requests are rejected; valid ones accepted; the same event delivered twice concurrently is processed once.
- FR-8: a diamond workflow runs steps in dependency order; killing a worker mid-step still finishes the run without re-running completed steps.
- FR-9: every endpoint has an integration test; the console renders each section (Playwright screenshots).
- FR-10: each `npm run drill:*` exits 0 and prints a result summary recorded in the README.

## 3. Identify invariants
Each invariant has an automated check, listed in section 11.

**Backbeat (jobs)**
- INV-1 **Single holder.** A job is held (state `running`) by at most one lease at a time. Concurrent claims never hand the same job to two workers while a lease is valid.
- INV-2 **Fencing.** Every claim mints a new lease token. Only the current token can heartbeat, complete or fail the job; a stale worker (expired lease, job re-claimed) gets `LeaseLost` and its result, and any success hook, has no effect.
- INV-3 **At-least-once.** Every committed job eventually reaches `succeeded`, `dead` or `cancelled`. A worker crash, an API crash after commit or a Postgres restart never loses it; an abandoned lease is redelivered after it expires.
- INV-4 **Retry schedule.** After failed attempt *n* < max, `run_at = failed_at + delay(n)`, where `delay` is the job's policy: exponential `min(cap, base·2^(n-1))` with the configured jitter (`none`, `full` in [0, d], `equal` in [d/2, d]). Delays never exceed the cap and are never negative.
- INV-5 **Dead-lettering.** A job never has more than `max_attempts` attempts. When the last allowed attempt fails or its lease expires, the job becomes `dead` with its error kept. Dead jobs are never claimed until an operator requeues them.
- INV-6 **Idempotent enqueue.** For a given `(queue, idempotency_key)` at most one job exists; repeats return the original job.
- INV-7 **Durable acknowledgement.** The API answers 2xx for an enqueue only after the insert has committed; an acknowledged job is always found after any crash.
- INV-8 **State machine.** Only these transitions happen, enforced by a database trigger: `available→running|cancelled`, `running→succeeded|available|dead`, `dead→available` (requeue), `dead→cancelled`. `succeeded` and `cancelled` are terminal.
- INV-9 **One job per schedule fire time**, however many schedulers run.

**Knock (webhooks)**
- INV-10 **Signed bytes.** Every attempt sends `Knock-Event-Id`, `Knock-Timestamp` and `Knock-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`, computed over exactly the bytes sent.
- INV-11 **Verification.** `verifyWebhook` accepts a request only if a `v1` signature matches under a constant-time compare and `|now − t| ≤ tolerance` (default 300 s). Forged, tampered, stale, future-dated, missing and malformed headers are rejected with a distinct reason.
- INV-12 **Stable identity.** An event's `event_id` and body are identical across every retry and replay; only `t` and the signature change.
- INV-13 **At-least-once delivery.** Every (event, endpoint subscribed when the event was emitted) pair gets a delivery that ends `succeeded` or `dead`, never lost on crashes. A 2xx is the only success.
- INV-14 **Transactional emission (outbox).** The event, its deliveries and their delivery jobs commit in the caller's transaction or not at all.
- INV-15 **Idempotent consumer.** The receiver helper runs the handler's effect at most once per `event_id`, even for concurrent duplicates, because the dedupe row and the effect commit together.
- INV-16 **Replay never rewrites history.** Replay adds new attempts to the same delivery (or a new delivery for an event); past attempts and the event payload are immutable.

**Cadence (workflows)**
- INV-17 **Valid graphs only.** A definition with a cycle, a duplicate step or an unknown dependency is rejected before any run is created.
- INV-18 **Dependency order.** A step is enqueued only after all its dependencies have succeeded; it receives exactly their stored outputs.
- INV-19 **Atomic step completion.** A step's output, its `succeeded` state, the completion of its job and the enqueueing of newly ready steps commit in one transaction, guarded by the job's lease token. Each step's output is written once.
- INV-20 **Crash recovery.** After a crash mid-step the run still finishes: the interrupted step is re-run (at-least-once per step) and steps that already succeeded are not re-run.
- INV-21 **Run outcome.** A run is `succeeded` iff every step succeeded, `failed` iff a step is dead; terminal runs change only by an explicit operator retry.

**Platform**
- INV-22 **Access.** When `BACKBEAT_TOKEN` is set every `/v1` route requires it (constant-time compare); the demo receiver accepts only correctly signed requests.

## 4. Design the architecture
```
           producers (your app, curl, console)
                         │  HTTP /v1  (Fastify + zod, bearer token)
                         ▼
 ┌──────────────── apps/platform: API process(es) ────────────────┐
 │  jobs routes ─► @backbeat/core.enqueue                         │
 │  webhook routes ─► @backbeat/knock.emit (same tx as caller)    │
 │  workflow routes ─► @backbeat/cadence.start                    │
 │  console + landing (static, apps/web build)                    │
 └─────────────────────────────┬──────────────────────────────────┘
                               │ SQL (one transaction per operation)
                               ▼
                    ┌──────────────────────┐
                    │  PostgreSQL 16       │  bb_jobs (the queue), bb_attempts,
                    │  single source of    │  bb_queues, bb_schedules,
                    │  truth               │  knock_*, cadence_*
                    └──────────┬───────────┘
              FOR UPDATE SKIP LOCKED claim │ lease token fencing
                               ▼
 ┌──────────────── apps/platform: worker process(es) ─────────────┐
 │  Worker runtime (poll, claim batch, run handlers, heartbeat)   │
 │   ├─ demo.* handlers                                           │
 │   ├─ knock.deliver ─► signed HTTP POST ─► receiver endpoint    │
 │   └─ cadence.step  ─► step handler, then completes + fans out  │
 │  Reaper (expired leases → retry or dead)                        │
 │  Scheduler (due schedules → jobs)                               │
 │  Cadence reconciler (dead step → failed run)                    │
 └────────────────────────────────────────────────────────────────┘
```
**Components and what each owns**
- `packages/core` (Backbeat): schema for jobs, attempts, queues, schedules; enqueue, claim, heartbeat, complete, fail, requeue, cancel; backoff maths; cron parser; worker runtime, reaper and scheduler. Depends only on `pg`.
- `packages/knock`: endpoint/event/delivery/attempt schema; `emit` (outbox); `sign` and `verifyWebhook`; the `knock.deliver` handler; replay; `createDedupe` idempotent-consumer helper. Depends on core.
- `packages/cadence`: DAG validation; run/step schema; `start`; the `cadence.step` handler; reconciler; run retry. Depends on core.
- `apps/platform`: Fastify API, worker entry point, demo handlers and demo receiver, migrations runner, drills and benchmarks.
- `apps/web`: console (React + Vite) and the static landing page.

**Boundaries.** Knock and Cadence never touch `bb_jobs` with SQL; they call core functions with the caller's transaction client. The API never runs handlers. Workers never serve HTTP (except metrics through the database). The web app talks only to `/v1`.

**Communication.** All coordination goes through Postgres rows. Workers poll (default 200 ms when idle, immediately while busy); `LISTEN/NOTIFY` wake-ups are an optimisation we leave out to keep failure modes simple (a missed notify must never lose work, so polling must exist anyway).

**Decisions and rejected alternatives**
- **Postgres as the queue** (`FOR UPDATE SKIP LOCKED` + leases). One store means enqueue can join the producer's transaction (the outbox property, INV-14) and a crash cannot split "job written" from "data written". Rejected: Redis/BullMQ (second store, no shared transaction, persistence tuning); RabbitMQ/Kafka (a broker to run, still need an outbox).
- **Leases with fencing tokens**, not advisory locks or held row locks. A held transaction per running job would pin a connection per job and fail on long jobs; advisory locks vanish with the session but leave no audit trail and cannot fence a stale worker that reconnects. Rejected: "state=running and hope".
- **Attempt counted at claim time.** A worker that crashes mid-job has used an attempt; otherwise a poison job that kills its worker would loop forever.
- **Delivery and step state derive from the job.** A Knock delivery and a Cadence step point at their current job; the job's state is the delivery's state. One source of truth avoids two state machines drifting. Step outputs are copied into the step row in the job's completion transaction.
- **Database clock (`now()`)** for leases, run_at and schedules, so workers on skewed machines agree.
- **Raw parameterised SQL**, as in Counterpoint and Latch. Rejected: an ORM (hides the locking clauses that are the point).
- **Timestamps in the signature, not in the body**, so the body (and `event_id`) are byte-identical across retries (INV-12), matching the capstone's webhook contract.

## 5. Design the data model
```
bb_queues(name PK, paused bool, visibility_ms int, max_attempts int, backoff jsonb, created_at)
bb_jobs(
  id bigserial PK, queue text FK, kind text, payload jsonb, priority int,
  state text CHECK in (available, running, succeeded, dead, cancelled),
  run_at timestamptz, attempts int ≥ 0, max_attempts int ≥ 1, CHECK attempts ≤ max_attempts,
  backoff jsonb, visibility_ms int,
  lease_token uuid, lease_owner text, lease_expires_at timestamptz,
  CHECK (state = 'running') = (lease_token IS NOT NULL),
  idempotency_key text, UNIQUE (queue, idempotency_key),
  result jsonb, last_error text, created_at, updated_at, finished_at)
  INDEX bb_jobs_claim (queue, priority DESC, run_at, id) WHERE state = 'available'
  INDEX bb_jobs_lease (lease_expires_at) WHERE state = 'running'
  TRIGGER bb_jobs_transition: rejects illegal state changes (INV-8)
bb_attempts(id, job_id FK, attempt int, worker text, lease_token uuid, started_at, finished_at,
            outcome in (running, succeeded, failed, lease_expired), error text, UNIQUE(job_id, attempt))
bb_schedules(name PK, queue, kind, payload, cron text NULL, interval_ms int NULL,
             CHECK exactly one of cron/interval, next_run_at, last_run_at, enabled)

knock_endpoints(id text PK 'ep_…', url, secret, event_types text[] ('*' = all), enabled, created_at)
knock_events(id text PK 'evt_…', type, payload jsonb, body text (exact JSON bytes), created_at)
knock_deliveries(id text PK 'dlv_…', event_id FK, endpoint_id FK, job_id FK bb_jobs, replays int,
                 created_at, UNIQUE(event_id, endpoint_id))
knock_attempts(id, delivery_id FK, job_attempt int, status_code int NULL, duration_ms int,
               error text NULL, signature_ts bigint, created_at)
knock_inbox(consumer text, event_id text, processed_at, PRIMARY KEY(consumer, event_id))   -- receiver side

cadence_runs(id text PK 'run_…', workflow text, input jsonb, graph jsonb (steps + deps snapshot),
             state in (running, succeeded, failed, cancelled), output jsonb, created_at, finished_at)
cadence_steps(run_id FK, step text, deps text[], state in (pending, queued, succeeded, dead),
              job_id FK NULL, output jsonb, executions int, PRIMARY KEY(run_id, step))
```
**Lifecycle.** Jobs and attempts are kept until pruned (`prune(olderThan)` deletes succeeded/cancelled jobs past retention; dead jobs are kept until requeued or discarded). Events are retained so replay works; attempts are pruned with their deliveries. Workflow runs are retained; pruning is an operator action. No personal data is required by any table; payloads are whatever the producer sends, so retention is the producer's policy.

## 6. Design interfaces and contracts
**Library interfaces (TypeScript)**
```ts
// core
enqueue(db, { queue, kind, payload, runAt?, delayMs?, priority?, maxAttempts?, backoff?, idempotencyKey? }) → Job
claim(db, { queues, workerId, limit }) → ClaimedJob[]          // each has leaseToken
heartbeat(db, job) / complete(db, job, result?, hook?) / fail(db, job, error) → throws LeaseLost
reapExpired(db) → { retried, dead }
requeue(db, id) · cancel(db, id) · pauseQueue(db, name, paused)
new Worker({ pool, queues: { [queue]: { handler, concurrency, onSuccess? } } }).start() / stop()
backoffDelay(policy, attempt, rng) · nextCron(expr, after)
// knock
createEndpoint(db, { url, eventTypes, secret? }) · emit(tx, { type, payload, id? }) → Event
signPayload(secret, body, t) · verifyWebhook({ secret, body, headers, toleranceSec?, now? }) → { ok, reason? }
createDedupe(pool, consumer).process(eventId, async (tx) => effect)  → { duplicate }
replayDelivery(db, id) · replayEvent(db, eventId)
// cadence
defineWorkflow({ name, steps: { [step]: { deps?, run(ctx), maxAttempts?, backoff? } } })
start(db, def, input) → Run · retryRun(db, runId) · reconcile(db)
```
**HTTP API (`/v1`, JSON, bearer token)**
- Jobs: `POST /v1/jobs`, `GET /v1/jobs?queue&state&limit&before`, `GET /v1/jobs/:id` (with attempts), `POST /v1/jobs/:id/requeue`, `POST /v1/jobs/:id/cancel`
- Queues: `GET /v1/queues` (counts by state, oldest available age), `POST /v1/queues/:name/pause`, `/resume`
- Dead letters: `GET /v1/dead-letters`, `POST /v1/dead-letters/requeue` (bulk by queue)
- Schedules: `GET/POST /v1/schedules`, `DELETE /v1/schedules/:name`
- Webhooks: `POST/GET /v1/endpoints`, `POST /v1/events` (emit), `GET /v1/events/:id`, `GET /v1/deliveries?state&endpoint`, `GET /v1/deliveries/:id` (attempts), `POST /v1/deliveries/:id/replay`, `POST /v1/events/:id/replay`
- Workflows: `GET /v1/workflows` (definitions), `POST /v1/workflows/:name/runs`, `GET /v1/runs`, `GET /v1/runs/:id`, `POST /v1/runs/:id/retry`
- `GET /v1/stats`, `GET /healthz` (process up), `GET /readyz` (database reachable)

**Webhook contract (external, consumed by the Mini Payments Rail)**
```
POST <endpoint url>
Content-Type: application/json
Knock-Event-Id: evt_…            stable across retries and replays
Knock-Timestamp: 1765280000      unix seconds at send time
Knock-Signature: t=1765280000,v1=<hex HMAC-SHA256(secret, "1765280000." + rawBody)>
Knock-Delivery-Attempt: 3
body: {"id":"evt_…","type":"payment.succeeded","created_at":"…","data":{…}}
```
Receiver rules: verify against the raw bytes before parsing; reject if `|now − t| > 300 s`; compare in constant time; dedupe on `id`; answer 2xx quickly (within the 10 s default timeout). Any non-2xx, timeout or connection error is retried. Several `v1=` entries may appear (reserved for secret rotation).

**Errors.** `{"error": {"code": "NOT_FOUND" | "VALIDATION" | "CONFLICT" | "UNAUTHORIZED" | "INVALID_STATE", "message": "…", "requestId": "…"}}`. Paths are versioned under `/v1`; breaking changes go to `/v2`.

## 7. Design business logic
- **Claim:** `WITH c AS (SELECT id FROM bb_jobs WHERE state='available' AND run_at<=now() AND queue = ANY($queues) AND queue NOT IN paused ORDER BY priority DESC, run_at, id LIMIT $n FOR UPDATE SKIP LOCKED) UPDATE … SET state='running', attempts=attempts+1, lease_token=gen_random_uuid(), lease_expires_at=now()+visibility … RETURNING *`, plus an attempt row, all in one statement/transaction.
- **Complete / fail:** `UPDATE … WHERE id=$1 AND lease_token=$2 AND state='running'`; zero rows → `LeaseLost`. Complete runs the queue's `onSuccess(tx, job, result)` hook in the same transaction (used by Cadence). Fail computes `delay = backoffDelay(policy, attempts)`; if `attempts ≥ max_attempts` → `dead`, else `available` at `now()+delay`.
- **Reaper:** every `reapIntervalMs`, `running` jobs with `lease_expires_at < now()` become `available` (with backoff) or `dead`; their attempt row is marked `lease_expired`. Any worker may run it; `SKIP LOCKED` keeps reapers from colliding.
- **Backoff:** `d = min(cap, base·2^(n−1))`; jitter `none → d`, `full → U[0,d]`, `equal → d/2 + U[0,d/2]`; fixed policy `d = base`.
- **Scheduler:** `SELECT … FROM bb_schedules WHERE enabled AND next_run_at<=now() FOR UPDATE SKIP LOCKED`; enqueue with idempotency key `sched:<name>:<fire time>`; set `next_run_at` to the next fire time after `now()` (missed fires are coalesced into one, stated as a rule).
- **Knock emit:** in the caller's transaction insert the event with its canonical body, then for each enabled endpoint whose `event_types` match, a delivery and a `knock.deliver` job (idempotency key = delivery id).
- **Knock deliver handler:** load delivery, event and endpoint; `t = now`; sign; POST with timeout; record an attempt row (its own small transaction, so it survives a later failure); 2xx → complete; else throw → core retry/dead.
- **Knock replay:** delivery replay enqueues a new job for the same delivery (`replays+1`) and repoints `job_id`; only allowed when the current job is terminal. Event replay does that for every delivery of the event.
- **Idempotent consumer:** `BEGIN; INSERT INTO knock_inbox … ON CONFLICT DO NOTHING; if 0 rows → COMMIT, duplicate; else run effect(tx); COMMIT`. A concurrent duplicate blocks on the primary key until the first commits, then sees the conflict.
- **Cadence start:** validate graph; insert run with graph snapshot, a step row per step (`pending`), and a `cadence.step` job for each root (`queued`), in one transaction.
- **Cadence step handler:** loads run input and dependency outputs, runs the step's function with `{ input, deps, runId, step, attempt, idempotencyKey: runId:step }`; the `onSuccess` hook (inside the job's completion transaction) sets the step `succeeded` with its output if still `queued`, then for each dependent whose deps are now all succeeded, enqueues its job; if every step succeeded, sets the run `succeeded` with the outputs of the sink steps.
- **Cadence reconcile:** marks steps whose job is `dead` as `dead` and their runs `failed`; re-enqueues any `pending` step whose deps all succeeded but has no job (defence in depth; should never fire, counted in stats).
- **Run retry:** for a failed run, requeue each dead step's job and set the run back to `running`.
- **Permissions:** single-operator platform; one bearer token for `/v1`. Multi-tenant keys are out of scope (P6 Credence/Portico will front this).

## 8. Map data and control flows
1. **Enqueue → run → done.** `POST /v1/jobs` → zod validation → `enqueue` → `INSERT … ON CONFLICT (queue, idempotency_key) DO NOTHING RETURNING` (or SELECT the existing row) → COMMIT → 201 (INV-7). Worker poll → claim statement (decision: priority, then run_at) → handler runs with heartbeats every `visibility/3` → `complete` with fencing → attempt row closed. Failure → `fail` → backoff decision → `available` later or `dead`.
2. **Webhook.** Producer transaction → `emit` writes event + deliveries + jobs → COMMIT (INV-14). Worker claims `knock.deliver` → sign (transformation: body + t → signature) → HTTP POST → attempt row → 2xx completes job (delivery `succeeded`) / error throws (retry or `dead`). Receiver: raw body → `verifyWebhook` (decision: accept/reject + reason) → `dedupe.process(event_id)` → effect committed with the inbox row.
3. **Workflow.** `POST /v1/workflows/:name/runs` → `start` (validation, graph snapshot, root jobs) → worker claims `cadence.step` → step function → `complete` + `onSuccess` hook in one transaction (step output, dependents enqueued, run outcome) → repeat until sinks done. Crash: lease expires → reaper → step job `available` → another worker re-runs only that step.

## 9. Identify failure and security cases
| Case | Must hold | Handling | Test or drill |
|---|---|---|---|
| Many workers claim at once | INV-1 | `FOR UPDATE SKIP LOCKED` + single lease token column | `claim.test.ts` 16 concurrent claimers × 2,000 jobs; fast-check interleavings |
| Worker kill -9 mid-job | INV-3, INV-5 | lease expires → reaper → retry or dead | `drill:worker-kill` |
| Stale worker finishes after its lease was taken | INV-2 | fencing token on every write | `lease.test.ts` "stale worker cannot complete" |
| Poison job crashes its worker every time | INV-5 | attempt counted at claim; reaper dead-letters at limit | `lease.test.ts` "lease expiry counts as an attempt" |
| API kill -9 mid-request | INV-6, INV-7 | commit before ack; client retries with the same idempotency key | `drill:api-kill` |
| Duplicate enqueue (client retry) | INV-6 | unique `(queue, idempotency_key)` | `enqueue.test.ts` 50 parallel duplicates |
| Postgres restart | INV-3, NFR-3 | pool errors caught, worker loop backs off and reconnects; leases resume from DB time | `drill:pg-restart` |
| Handler hangs | INV-3 | heartbeats would keep a hung async handler's lease alive forever, so each queue has a handler `timeoutMs`; past it the attempt is failed and the handler's late result is ignored | `worker.test.ts` "handler timeout fails the attempt" |
| Retry storm | INV-4 | capped exponential backoff with jitter | `backoff.test.ts` (property) + `retry.test.ts` (DB) |
| Illegal state change by a bug or operator | INV-8 | DB trigger | `state.test.ts` |
| Two schedulers | INV-9 | `SKIP LOCKED` + idempotency key per fire time | `schedule.test.ts` |
| Slow webhook receiver | INV-13 | per-attempt timeout → retry | `drill:webhook`, `deliver.test.ts` |
| Failing/down receiver | INV-13, INV-5 | backoff, dead after limit, replay | `drill:webhook`, `deliver.test.ts` |
| Forged / tampered / stale / future webhook | INV-11 | HMAC + constant-time compare + tolerance | `signature.test.ts` (unit + fast-check) |
| Receiver gets duplicates | INV-15 | inbox table in the effect's transaction | `dedupe.test.ts` concurrent duplicates |
| Crash between producer commit and send | INV-14 | outbox: delivery job committed with the event | `emit.test.ts` rollback leaves nothing; commit leaves job |
| Worker kill -9 mid-step | INV-19, INV-20 | lease expiry re-runs the step; completed steps are persisted | `recovery.test.ts`, `drill:workflow` |
| Cyclic workflow definition | INV-17 | validation at define time | `graph.test.ts` (fast-check random DAGs and cycles) |
| Unauthorised API call | INV-22 | bearer token, constant-time | `api.test.ts` |
| Malformed input | robustness | zod on every body/query; 400 with code | `api.test.ts` |
| SSRF via endpoint URL | safety | only `http(s)`; `KNOCK_ALLOW_PRIVATE=0` blocks loopback/private addresses (default allows them, because the demo receiver is local) | `api.test.ts` "rejects non-http endpoint", README limit |
| Huge payloads | availability | Fastify body limit 256 KB | `api.test.ts` |

## 10. Implement incrementally
Built in this order; each slice ended with its tests green and a commit (see `git log`).
1. **Core queue:** schema, enqueue (idempotent), SKIP LOCKED claim with lease tokens, fenced complete/fail, backoff, reaper, requeue/cancel, the state-machine trigger. Demo: 16 claimers over 2,000 jobs, each claimed once.
2. **Schedules:** 5-field cron and intervals, one job per fire time.
3. **Worker runtime:** polling per queue, heartbeats, handler timeouts, graceful stop, simulated crash for tests.
4. **Knock:** signing and verification first (pure), then transactional emit, the delivery handler on Backbeat, replay, the dedupe kit.
5. **Cadence:** graph validation, runs and steps, completion hook with fan-out under a run lock, reconciler, retry and cancel.
6. **Platform:** Fastify API, worker process, demo receiver.
7. **Drills:** worker kill, API kill, Postgres restart, webhook receivers, workflow kill. The drills found two real bugs, fixed in core with regression tests (section 11).
8. **Benchmarks, console, landing, docs.**

9. **Riff (25.3) and Railyard (25.4)**, added after the first release as libraries with their own blueprints (`docs/RIFF.md`, `docs/RAILYARD.md`, invariants INV-R1..R7 and INV-Y1..Y8) and tests. No drills, API or console yet. See README "What is not built".

## 11. Test and verify
134 automated tests (vitest + fast-check) against a real Postgres 16, plus five scripted drills.

| Requirement | Invariant | Proven by |
|---|---|---|
| FR-2 | INV-1 single holder | `packages/core/test/claim.test.ts` "16 concurrent claimers over 2,000 jobs", "a running job is never handed to a second claimer", property "random interleavings ... never give two valid leases"; `worker.test.ts` "4 workers x 8 slots over 600 jobs, no two handlers ever run the same job at once"; drill `worker-kill` "attempts never overlapped" |
| FR-2 | INV-2 fencing | `lease.test.ts` "a stale worker cannot complete, fail or heartbeat", "a stale worker's success hook never runs", "a hook that throws rolls the completion back"; `cadence/test/recovery.test.ts` "the crashed worker coming back late cannot overwrite the step" |
| FR-2, NFR-3 | INV-3 at-least-once | `lease.test.ts` "an abandoned job ... is redelivered"; `worker.test.ts` "a worker that crashes mid-job loses nothing", property "300 jobs through workers that crash at random"; drills `worker-kill`, `pg-restart` |
| FR-3 | INV-4 retry schedule | `backoff.test.ts` (exact schedule, property: bounds, jitter band, monotone ceiling); `retry.test.ts` "each failure schedules the next attempt exactly backoff(n) after the failure", "full jitter: every scheduled delay is inside [0, ceiling]"; `worker.test.ts` "retries a failing handler with backoff" |
| FR-3, FR-4 | INV-5 dead letters | `retry.test.ts` "after max attempts the job is dead ... never claimed", "a permanent error dead-letters at once", "requeue gives a dead job a fresh budget"; `lease.test.ts` "lease expiry counts as an attempt"; `knock/test/deliver.test.ts` "an endpoint that is always down ends dead"; drill `webhook` (dead endpoint) |
| FR-1 | INV-6 idempotent enqueue | `enqueue.test.ts` "50 parallel enqueues with one idempotency key"; `api.test.ts` "creates (201), repeats idempotently (200, same id)"; drill `api-kill` |
| FR-9 | INV-7 durable ack | drill `api-kill` (every acknowledged key found after 6 SIGKILLs; 36 committed-but-unacknowledged requests returned the original job on retry) |
| FR-4 | INV-8 state machine | `state.test.ts` (all 20 from→to pairs, terminal immutability, attempts monotone, lease iff running) |
| FR-5 | INV-9 schedules | `schedule.test.ts` "10 concurrent schedulers create exactly one job per fire time", "a fire time ... is not fired again" |
| FR-6 | INV-10 signed bytes | `knock/test/signature.test.ts` "HMAC-SHA256 over '<t>.<raw body>'"; `deliver.test.ts` "the receiver gets the stored body byte-for-byte, signed" |
| FR-7 | INV-11 verification | `signature.test.ts` forged, tampered, re-timestamped, stale (and boundary), future, missing and malformed headers, event-id mismatch, rotation, two properties (round trip and any flipped byte; freshness is exactly the tolerance); `api.test.ts` "the demo receiver rejects unsigned and forged requests"; drill `webhook` (0 rejected out of every request) |
| FR-6 | INV-12 stable identity | `deliver.test.ts` "a receiver failing 3 times gets the same id and body on attempt 4"; `emit.test.ts` "emitting with your own id is idempotent" |
| FR-6 | INV-13 at-least-once delivery | `deliver.test.ts` "a worker crash mid-request redelivers", slow receiver, 3xx/4xx retried; drills `webhook`, `pg-restart` |
| FR-6 | INV-14 outbox | `emit.test.ts` "rolled back with the caller's transaction", "committed ... one delivery and one job per matching endpoint"; `enqueue.test.ts` rollback; drill `api-kill` (every event has exactly one delivery and job) |
| FR-7 | INV-15 idempotent consumer | `dedupe.test.ts` "30 concurrent deliveries of one event id apply the effect once", "a failed effect is not recorded", end to end with lost acks; drill `webhook` (each receiver applied each event once) |
| FR-6 | INV-16 replay | `deliver.test.ts` "replay of a dead delivery after the receiver recovers", "replay of an in-flight delivery is refused", append-only trigger; `emit.test.ts` "events are immutable" |
| FR-8 | INV-17 valid graphs | `cadence/test/graph.test.ts` (property: any DAG accepted in topological order; property: any back edge rejected; self, unknown and duplicate deps) |
| FR-8 | INV-18 dependency order | `run.test.ts` "steps start only after their dependencies finished"; drill `workflow` "no step started before its dependency succeeded" |
| FR-8 | INV-19 atomic completion | `run.test.ts` "60 diamond runs on 3 workers ... never strand their dependent"; `recovery.test.ts` "cannot overwrite the step or enqueue twice" (and the output-once trigger) |
| FR-8 | INV-20 crash recovery | `recovery.test.ts` "a worker crashing mid-step: the run finishes, only the interrupted step re-runs", reconciler repair; drill `workflow` (10 kills, 150 runs) |
| FR-8 | INV-21 run outcome | `run.test.ts` "a step out of attempts fails the run; dependents never run; retryRun finishes it", "an operator requeue ... revives the run" |
| FR-9 | INV-22 access | `platform/test/api.test.ts` "rejects /v1 without a token or with a wrong one" |

**Bugs the drills found (with regression tests in `packages/core/test/resilience.test.ts`):**
1. A worker joining a running fleet re-ran the idempotent schema DDL (`CREATE OR REPLACE FUNCTION`, `DROP/CREATE TRIGGER`), whose ACCESS EXCLUSIVE lock deadlocked with live claims (`drill:worker-kill`). Fix: each schema script's hash is recorded, and applied scripts are skipped.
2. When Postgres crashed, `pg` emitted `error` on clients checked out mid-transaction; with no listener that killed API and worker processes (`drill:pg-restart`, intermittent). Fix: an error listener on every client at connect, and broken clients are destroyed on release. The regression test fails without the fix (unhandled "Connection terminated").

## 12. Deploy and observe
- **Environments:** local only. One Postgres 16; any number of `npm run api` and `npm run worker` processes. Nothing is deployed (the brief excluded hosted services).
- **Logs:** workers write JSON lines with the job id, queue and error; the API logs requests with `LOG_REQUESTS=1` and redacts `authorization`.
- **Metrics:** `/v1/stats` (counts by state, queue lag as the oldest due job's age, throughput over the last minute, delivery and run states). There is no Prometheus endpoint yet.
- **Alerts (to add when deployed):** dead letters growing, the oldest due job older than N seconds, deliveries stuck in retrying, runs failed.
- **Runbook:** README "Runbook".
- **Known limits:** README "Status and limits".

---

## Definition of done
- [x] Stages 1 to 9 written before code (first commit)
- [x] Every invariant has an automated check (section 11)
- [x] Every failure case in stage 9 has a test or a drill
- [ ] Deployed: no (local only, by the brief); observable through `/v1/stats` and JSON logs; documented
- [x] Limits stated honestly (README)
