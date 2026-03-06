# Railyard (module 25.4): a distributed task scheduler, blueprint

Written before the code. Railyard lives in `packages/railyard`, same Postgres, same conventions.
Backbeat workers pull any job from a queue. In Railyard a **coordinator assigns** each task to a
specific **worker machine**, balancing load by capacity, and tracks that worker with a
**lease** kept alive by **heartbeats**. If the worker dies, the lease expires and the task is
reassigned. Every assignment mints a **fencing token**, so a zombie worker that wakes up after its
task moved on cannot complete it or write through the fence.

## 1. Problem and scope
Submit tasks (kind, payload, attempts, lease length). Workers register with a capacity and run
handlers for the kinds they know. The coordinator (any number of copies may run) reaps expired
leases and assigns pending tasks to the least loaded live worker.

Non-goals: sharding across databases or leader election beyond a database advisory lock; cron
schedules (Backbeat has them); DAGs (Cadence has them); exactly-once side effects (use the
fenced store or idempotent effects); worker authentication.

## 2. Requirements
- FR-1 `submit` creates a task, idempotent by optional key.
- FR-2 A worker registers, heartbeats, and receives only tasks assigned to it, never more than
  its capacity.
- FR-3 The coordinator assigns pending tasks to live workers (heartbeat within `workerTimeoutMs`),
  least loaded first.
- FR-4 A worker completes or fails its task by presenting the fencing token.
- FR-5 If a worker stops heartbeating, its tasks return to pending after the lease expires and run
  on another worker, until `maxAttempts` is used up, then `failed`.
- FR-6 A fenced resource store rejects writes carrying an older token than one it has seen.

## 3. Invariants
- INV-Y1 **Single holder.** A task is `assigned` to at most one worker with one token.
- INV-Y2 **Monotonic fencing tokens.** Every assignment takes `nextval` of one sequence; for a task
  its tokens strictly increase with each reassignment.
- INV-Y3 **Fenced completion.** `complete`/`fail`/heartbeat-extension succeed only with the task's
  current token while `assigned`; otherwise `StaleToken`, with no effect.
- INV-Y4 **Fenced writes.** The resource store accepts a write only if its token is >= the highest
  token it has accepted for that key, so a zombie's late write is rejected.
- INV-Y5 **At-least-once.** A submitted task ends `succeeded` or `failed`; a dead worker never
  strands it.
- INV-Y6 **Attempt budget.** `attempts <= max_attempts`; an attempt is counted at assignment, so a
  task that kills every worker cannot loop forever.
- INV-Y7 **Capacity.** No worker holds more than its capacity (assignments are made under an
  advisory lock, so concurrent coordinators cannot overshoot).
- INV-Y8 **Terminal states are final** (trigger): `succeeded` and `failed` never change.

## 4. Design
Tables: `ry_tasks` (state, attempts, max_attempts, assigned_worker, fence_token, lease_expires_at,
run_at, result, last_error), `ry_workers` (capacity, last_heartbeat), `ry_resources` (key,
last_token, value), sequence `ry_fence_seq`. Time is the database clock.
- **Assign** (one transaction, `pg_advisory_xact_lock`): pick pending due tasks `FOR UPDATE SKIP
  LOCKED`, compute each live worker's free slots, give each task to the least loaded worker.
- **Reap:** assigned tasks with `lease_expires_at < now()` go back to pending (attempt already
  counted) or `failed` at the limit.
- **Worker:** a heartbeat timer (lease/3) refreshes the worker row and extends the leases of the
  tasks it believes it holds; the response tells it which tokens are no longer valid. A poll loop
  starts newly assigned tasks. Test hooks: `crash()` (kill -9: stop everything, report nothing)
  and `freeze()`/`thaw()` (a paused process: handlers keep going, heartbeats stop).

## 5. Failure cases and proof
| Case | Handling | Test |
|---|---|---|
| Worker killed mid-task | lease expiry, reassign | `crash.test.ts` |
| Zombie completes late | `StaleToken` | `fencing.test.ts` |
| Zombie writes late | fenced store rejects | `fencing.test.ts` |
| Many workers killed at random | all tasks finish | `crash.test.ts` (crash simulation) |
| Two coordinators | no over-assignment | `assign.test.ts` |
| Poison task | fails at the limit | `assign.test.ts` |

## 6. Known limits (stated up front)
One Postgres is the coordinator's state; handlers must be idempotent or use the fenced store;
the lease must exceed the longest GC or network pause for zombies to be rare (fencing makes them
harmless, not impossible); no task priorities or placement labels; workers poll.
