# Riff (module 25.3): a partitioned-log message broker, blueprint

Written before the code. Riff lives in `packages/riff` inside the Backbeat programme repo and uses
the same Postgres as the other modules (it depends on `@backbeat/core` only for the pool,
`withTx` and the schema runner). Backbeat is a queue (a message is consumed and gone); Riff is a
log (a message stays, and each consumer group keeps its own position).

## 1. Problem and scope
Apps publish records to named **topics**. A topic has a fixed number of **partitions**; each
partition is an append-only log with dense offsets 0, 1, 2, .... **Consumer groups** read a topic:
each partition is read by exactly one member of the group at a time, in offset order. Members
**commit** offsets, so a restarted consumer resumes where the group left off. When members join,
leave or die, partitions are **rebalanced**.

Non-goals: replication or multi-node storage (one Postgres is the single log), retention and
compaction, exactly-once delivery (the contract is at-least-once with ordered per-partition
reads), a network protocol (Riff is a library; the HTTP surface is not part of this module),
transactions across partitions.

## 2. Requirements
- FR-1 `createTopic(name, partitions)` is idempotent for the same count and rejects a different one.
- FR-2 `append(topic, records)` assigns each record a partition (explicit, by key hash, else
  round-robin) and a dense offset, and returns `{partition, offset}` per record.
- FR-3 `Consumer.join()` registers a member and returns its partition assignment;
  `poll()` returns records from assigned partitions in offset order, starting at the group's
  committed offset.
- FR-4 `commit()` stores the next offset to read for every assigned partition the member advanced.
- FR-5 A consumer that restarts (new member, same group) resumes from the committed offsets;
  uncommitted records are delivered again.
- FR-6 Membership changes (join, leave, heartbeat timeout) rebalance the group; a member that
  stops heartbeating is removed and its partitions are reassigned.

## 3. Invariants
- INV-R1 **Dense, ordered offsets.** For one partition the committed offsets are exactly
  0..n-1 with no gaps or duplicates, and offset order equals commit order, under concurrent
  producers. Offsets are allocated by incrementing a per-partition counter row inside the
  appending transaction, so a rollback leaves neither a record nor a gap.
- INV-R2 **Per-key order.** Records with the same key go to the same partition, and a producer
  that awaits each append sees its records in that order in the log.
- INV-R3 **Append-only.** A record is never updated or deleted (trigger).
- INV-R4 **Single reader.** At the current generation each partition of a group is assigned to
  at most one member, and every partition is assigned when the group has members.
- INV-R5 **Fenced commits.** A commit succeeds only if the member holds the partition at the
  group's current generation. A zombie member that was rebalanced away gets `StaleGeneration`
  and cannot move the group's offset. Commits never move backward and never pass the log end.
- INV-R6 **At-least-once resume.** After any restart or rebalance a partition is read from
  the group's committed offset: every record is delivered at least once, and nothing before the
  commit is delivered again.
- INV-R7 **Group isolation.** Groups have independent offsets over the same log.

## 4. Design
Tables (`packages/riff/src/schema.sql`): `riff_topics`, `riff_partitions(next_offset)`,
`riff_records(topic, partition, offset)`, `riff_groups(generation, session_ms)`,
`riff_members(last_heartbeat)`, `riff_assignments`, `riff_commits(next_offset)`.

- **Append:** `UPDATE riff_partitions SET next_offset = next_offset + n ... RETURNING` takes the
  partition row lock, which serialises producers on one partition until commit, then the records
  are inserted at the reserved offsets. Partitions are locked in ascending order to avoid deadlocks.
- **Group coordinator in the database.** `rebalance(tx)` takes the group row `FOR UPDATE`, drops
  members whose `last_heartbeat` is older than `session_ms` (database clock), range-assigns
  partitions over the sorted member ids, and bumps `generation`.
- **Commit fencing.** Commit takes the group row `FOR SHARE`, so it cannot interleave with a
  rebalance, then checks generation and ownership.
- **Consumer** keeps in-memory positions; on a generation change seen via heartbeat it reloads
  the assignment and resets positions to the committed offsets (eager rebalance, at-least-once).
- Rejected: a log file per partition (second store, no shared transaction, harder to test crashes);
  one message-per-row queue with SKIP LOCKED (that is Backbeat, with no replay and no ordering across
  consumers).

## 5. Failure cases and proof
| Case | Handling | Test |
|---|---|---|
| Concurrent producers | row-locked counter, dense offsets | `append.test.ts` |
| Rolled-back append | no record, no gap | `append.test.ts` |
| Consumer restarts | resume at committed offset | `consume.test.ts` |
| Member joins / leaves / dies | rebalance, generation bump | `rebalance.test.ts` |
| Zombie commits after rebalance | `StaleGeneration` | `rebalance.test.ts` |
| Two groups | independent offsets | `consume.test.ts` |

## 6. Known limits (stated up front)
One Postgres, no replication; no retention, so the log only grows; eager rebalances stop
the whole group briefly; offsets are JS numbers (safe up to 2^53); a partition's append
throughput is bounded by its counter row lock; no long-poll (consumers poll).
