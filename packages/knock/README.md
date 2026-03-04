# @backbeat/knock: signed webhook delivery (module 16, Knock)

```ts
import { createEndpoint, emit, deliveryQueue, DELIVER_QUEUE, verifyWebhook, createDedupe } from "@backbeat/knock";

// sender
const ep = await createEndpoint(pool, { url: "https://merchant.example/hooks", eventTypes: ["payment.*"] }); // ep.secret: shown once
await withTx(pool, async (tx) => {
  await tx.query("UPDATE payments SET state = 'succeeded' WHERE id = $1", [id]);
  await emit(tx, { type: "payment.succeeded", id: `evt_${id}`, data: { id, amount } }); // commits with your write
});
new Worker({ pool, queues: { [DELIVER_QUEUE]: deliveryQueue(pool) } }).start();

// receiver
const v = verifyWebhook({ secret, rawBody, headers }); // { ok, eventId, event } or { ok: false, reason }
if (!v.ok) return reply.code(400).send(v.reason);
await createDedupe(pool, "billing").process(v.eventId, (tx) => bookPayment(tx, v.event)); // once per event id
```

The contract is in `docs/api.md` ("The webhook contract"):

- an HMAC-SHA256 signature over `"<t>.<raw body>"`;
- a stable event id and byte-identical body on every retry and replay;
- a 300-second tolerance on the timestamp;
- only a 2xx counts as delivered;
- backoff, then dead-lettering;
- replay of a delivery, an event, or every dead delivery of an endpoint.

A delivery's state is its current Backbeat job's state, so there is one state machine, not two.
