# @backbeat/core: the job queue (module 15, Backbeat)

A Postgres job queue. The only dependency is `pg`.

```ts
import { applySchemas, coreSchemaSql, createPool, enqueue, Worker, PermanentError } from "@backbeat/core";

const pool = createPool(process.env.DATABASE_URL!);
await applySchemas(pool, [coreSchemaSql()]);

await enqueue(pool, { queue: "emails", kind: "receipt", payload: { to: "a@example.test" }, idempotencyKey: "order-42",
  maxAttempts: 5, backoff: { kind: "exponential", baseMs: 1000, capMs: 300_000, jitter: "full" } });

new Worker({
  pool,
  queues: {
    emails: {
      concurrency: 8,
      timeoutMs: 30_000,
      handler: async (job, ctx) => {
        // ctx.signal aborts when the lease is lost or the timeout passes; pass it to fetch().
        if (!job.payload) throw new PermanentError("no payload"); // dead-letter now, no retries
        return { sent: true }; // stored as the job's result
      },
    },
  },
}).start();
```

- **Claim:** one statement, `FOR UPDATE SKIP LOCKED`, which sets `running`, counts the attempt and mints a `lease_token` (uuid).
- **Fencing:** `complete`, `fail` and `heartbeat` all match on `(id, lease_token, state = 'running')`. A stale worker gets `LeaseLost` and changes nothing.
- **Leases:** the worker heartbeats every `visibilityMs / 3`. The reaper (any process) returns expired leases to `available` with backoff, or to `dead` at the limit.
- **Outbox:** pass a transaction client to `enqueue` and the job commits with your own writes.
- **Hooks:** `onSuccess(tx, job, result)` runs in the completion transaction (Cadence uses it).
- **Schedules:** `upsertSchedule({ name, queue, kind, cron | everyMs })`. The scheduler runs inside every Worker; each fire time is one job.
- **State machine:** enforced by a database trigger (`available→running|cancelled`, `running→succeeded|available|dead`, `dead→available|cancelled`).
