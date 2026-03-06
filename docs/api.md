# HTTP API reference (`/v1`)

All `/v1` routes take and return JSON. When `BACKBEAT_TOKEN` is set, every `/v1` route needs
`Authorization: Bearer <token>` (compared in constant time). Bodies are validated with zod; unknown
fields are rejected. The body limit is 256 KB.

**Errors:** `{"error": {"code": "...", "message": "...", "requestId": "..."}}`

| Code | Status | When |
|---|---|---|
| `VALIDATION` | 400 | bad body, query or JSON; a cyclic workflow |
| `UNAUTHORIZED` | 401 | missing or wrong token |
| `NOT_FOUND` | 404 | unknown job, delivery, event, run, schedule or workflow |
| `INVALID_STATE` | 409 | e.g. requeue a job that is not dead; replay an in-flight delivery; retry a run that has not failed |
| `PAYLOAD_TOO_LARGE` | 413 | body over 256 KB |

Breaking changes go to `/v2`.

## Jobs (Backbeat)

| Method and path | Body or query | Returns |
|---|---|---|
| `POST /v1/jobs` | `queue`, `kind`, `payload?`, `priority?`, `runAt?` (ISO), `delayMs?`, `maxAttempts?` (1-100), `backoff?` `{kind: exponential\|fixed, baseMs, capMs, jitter: none\|full\|equal}`, `visibilityMs?`, `idempotencyKey?` | `201 {job}` when created, `200 {job}` when the key already exists (same job). Sent only after COMMIT. |
| `GET /v1/jobs` | `queue?`, `state?`, `kind?`, `limit?` (≤500), `before?` (id, keyset paging) | `{jobs}` newest first |
| `GET /v1/jobs/:id` | | `{job, attempts}` |
| `POST /v1/jobs/:id/requeue` | | dead → available with a fresh attempt budget |
| `POST /v1/jobs/:id/cancel` | | available or dead → cancelled |
| `GET /v1/queues` | | counts by state, due jobs, oldest due age, done in the last minute, paused |
| `POST /v1/queues/:name/pause`, `/resume` | | stops or resumes claims |
| `GET /v1/dead-letters` | `queue?`, `limit?` | dead jobs |
| `POST /v1/dead-letters/requeue` | `{queue}` | `{requeued: n}` |
| `GET /v1/schedules` · `POST /v1/schedules` · `DELETE /v1/schedules/:name` | `name`, `queue`, `kind`, `payload?`, exactly one of `cron` (5 fields, UTC) or `everyMs` (≥1000) | |

```bash
curl -s localhost:8080/v1/jobs -H "authorization: Bearer $T" -H 'content-type: application/json' \
  -d '{"queue":"emails","kind":"receipt","payload":{"to":"a@example.test"},"idempotencyKey":"order-42"}'
```

## Webhooks (Knock)

| Method and path | Body or query | Returns |
|---|---|---|
| `POST /v1/endpoints` | `url` (http/https; private hosts blocked when `KNOCK_ALLOW_PRIVATE=0`), `eventTypes?` (`*`, exact, or prefix `payment.*`), `maxAttempts?`, `timeoutMs?`, `backoff?`, `description?` | `201 {endpoint}` including `secret` (shown once) |
| `GET /v1/endpoints` | | endpoints, no secrets |
| `POST /v1/endpoints/:id/disable`, `/enable` | | |
| `POST /v1/events` | `type`, `data`, `id?` (your own id makes emission idempotent) | `201 {event}` with its delivery ids, `200` if the id exists |
| `GET /v1/events`, `GET /v1/events/:id` | | event with body and deliveries |
| `POST /v1/events/:id/replay` | | `{replayed, skipped}` (in-flight deliveries are skipped) |
| `GET /v1/deliveries` | `state?` (pending, delivering, retrying, delivered, dead, cancelled), `endpoint?`, `event?`, `limit?` | |
| `GET /v1/deliveries/:id` | | delivery with `attemptLog` (status, duration, error, response snippet, signature timestamp) |
| `POST /v1/deliveries/:id/replay` | | `202 {deliveryId, jobId}`; `409` while in flight |

### The webhook contract (what a receiver sees)

```
POST <endpoint url>
Content-Type: application/json
Knock-Event-Id: evt_...              stable across retries and replays
Knock-Timestamp: 1765280000          unix seconds at send time
Knock-Signature: t=1765280000,v1=<hex HMAC-SHA256(secret, "1765280000." + raw body)>
Knock-Delivery-Attempt: 3

{"id":"evt_...","type":"payment.succeeded","created_at":"2026-12-09T08:00:00.000Z","data":{...}}
```

Receiver rules, all implemented by `verifyWebhook` and `createDedupe` in `@backbeat/knock`:

1. Verify against the raw body bytes, before parsing.
2. Reject when `|now - t| > 300` seconds (stale or future).
3. Compare signatures in constant time. Several `v1=` values may appear during secret rotation.
4. Trust the `id` in the signed body; the header must match it.
5. Dedupe on the event id in the same transaction as the effect.
6. Answer 2xx quickly. Anything else, a timeout or a refused connection is retried with backoff, then dead-lettered.

## Workflows (Cadence)

| Method and path | Body or query | Returns |
|---|---|---|
| `GET /v1/workflows` | | definitions with steps and dependencies |
| `POST /v1/workflows/:name/runs` | `input?`, `idempotencyKey?` | `201 {run}`, `200` for an existing key |
| `GET /v1/runs` | `state?`, `workflow?`, `limit?` | runs with progress |
| `GET /v1/runs/:id` | | run with steps (state, attempts, executions, output, job id) |
| `POST /v1/runs/:id/retry` | | failed → running; requeues the dead steps |
| `POST /v1/runs/:id/cancel` | | |

## Other

`GET /v1/stats` (totals, per-queue stats, delivery and run counts) · `GET /healthz` (process up) ·
`GET /readyz` (database reachable, else 503) · `POST /demo/receiver/:mode` (`ok`, `flaky`, `slow`,
`down`: the demo receiver; it accepts only correctly signed requests).
