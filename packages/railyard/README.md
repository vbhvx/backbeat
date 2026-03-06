# @backbeat/railyard: distributed task scheduler (module 25.4, Railyard)

Design and invariants: `docs/RAILYARD.md`.

```ts
import { submit, Coordinator, RailyardWorker } from "@backbeat/railyard";

await submit(pool, { kind: "resize", payload: { id: 7 }, leaseMs: 10_000, maxAttempts: 3 });

new Coordinator({ pool }).start();          // run one or several, anywhere: reaps dead leases, assigns pending tasks

await new RailyardWorker({                  // one per machine
  pool, id: "machine-a", capacity: 4,
  handlers: {
    resize: async (ctx) => {
      // ctx.token is this attempt's fencing token; ctx.signal aborts if the lease is lost
      await ctx.fencedWrite("thumb:7", { url });   // rejected (false) if a newer attempt exists
      return { ok: true };
    },
  },
}).start();
```

The coordinator picks the live worker with the most free slots. A worker heartbeats every
`heartbeatMs` (keep it well under `leaseMs`), which extends the leases of the tasks it holds.
When a worker stops, its lease expires, the task returns to `pending` and runs elsewhere with a
higher token; the old holder's `complete`, `fail` and fenced writes get `StaleToken` / `false`.
Handlers still have to be idempotent: a task can run twice (at-least-once).

Test hooks: `worker.crash()` (kill -9) and `worker.freeze()`/`thaw()` (a paused process).
Not built: priorities, placement labels, cron, multi-database coordination. See `docs/RAILYARD.md` section 6.
