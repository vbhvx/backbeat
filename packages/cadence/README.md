# @backbeat/cadence: workflows (module 20, Cadence)

```ts
import { createCadence, defineWorkflow, STEP_QUEUE } from "@backbeat/cadence";

const order = defineWorkflow({            // throws on cycles and unknown or self dependencies
  name: "order",
  steps: {
    reserve: { run: async (ctx) => ({ ok: true }) },
    charge:  { deps: ["reserve"], maxAttempts: 4, run: async (ctx) => charge(ctx.input, ctx.idempotencyKey) },
    ship:    { deps: ["charge"], run: async (ctx) => ({ tracking: "..." }) },
    receipt: { deps: ["charge"], run: async (ctx) => ({ sent: true }) },
    close:   { deps: ["ship", "receipt"], run: async (ctx) => ctx.deps.ship },
  },
});
const cadence = createCadence(pool, [order]);
new Worker({ pool, queues: { [STEP_QUEUE]: cadence.queue }, tasks: [cadence.task] }).start();
await cadence.start("order", { id: 7 }, { idempotencyKey: "order-7" });
```

- Each step is a Backbeat job, so it gets leases, retries and dead letters.
- One transaction (under the run's row lock) does four things:
  - completes the step's job, fenced by its lease;
  - stores the step's output, once (a trigger forbids rewriting it);
  - enqueues the steps that are now ready;
  - finishes the run.
- A crash re-runs only the step that was in flight. Steps should key their side effects on `ctx.idempotencyKey`.
- The reconciler marks runs failed when a step job dies, revives runs whose dead step was requeued, and repairs a ready step with no job (defence in depth).
