# @backbeat/riff: partitioned-log message broker (module 25.3, Riff)

Design and invariants: `docs/RIFF.md`.

```ts
import { createTopic, append, Consumer } from "@backbeat/riff";

await createTopic(pool, "orders", 4);
await append(pool, "orders", [{ key: "customer-7", value: { id: 1 } }]); // same key, same partition, in order

const c = new Consumer({ pool, group: "billing", topic: "orders" });
await c.join();                  // partitions assigned (range assignment)
const recs = await c.poll();     // in offset order within each partition
await handle(recs);
await c.commit();                // after processing: at-least-once. A restart resumes here.
```

Pass a client inside your own transaction to `append` to publish atomically with your writes.
A consumer must call `poll()` (which heartbeats) more often than `sessionMs` (default 10 s) or
it is removed and its partitions go to the others; its late commit then fails with `StaleGeneration`.

Not built: replication, retention, long-poll, cooperative rebalancing. See `docs/RIFF.md` section 6.
