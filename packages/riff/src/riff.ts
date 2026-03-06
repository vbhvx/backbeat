import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { NotFound, ValidationError, withTx, type Pool, type PoolClient, type Queryable } from "@backbeat/core";

const here = dirname(fileURLToPath(import.meta.url));
export const riffSchemaSql = (): string => readFileSync(join(here, "schema.sql"), "utf8");

/** The commit came from a member that no longer holds the partition at the group's current generation (INV-R5). */
export class StaleGeneration extends Error {
  readonly code = "STALE_GENERATION";
  constructor(message = "stale generation: the group was rebalanced") {
    super(message);
    this.name = "StaleGeneration";
  }
}

/** The member is not in the group (never joined, left, or was removed after missing heartbeats). Join again. */
export class UnknownMember extends Error {
  readonly code = "UNKNOWN_MEMBER";
  constructor(member: string) {
    super(`member ${member} is not in the group; join again`);
    this.name = "UnknownMember";
  }
}

// ---------------------------------------------------------------------------------------------
// Topics

export type Topic = { name: string; partitions: number };

export async function createTopic(db: Pool, name: string, partitions: number): Promise<Topic> {
  if (!Number.isInteger(partitions) || partitions < 1 || partitions > 256) throw new ValidationError("partitions must be an integer from 1 to 256");
  return withTx(db, async (tx) => {
    const ins = await tx.query("INSERT INTO riff_topics (name, partitions) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING RETURNING name", [name, partitions]);
    if (ins.rows[0]) {
      await tx.query("INSERT INTO riff_partitions (topic, partition) SELECT $1, g FROM generate_series(0, $2 - 1) g", [name, partitions]);
      return { name, partitions };
    }
    const have = await tx.query<{ partitions: number }>("SELECT partitions FROM riff_topics WHERE name = $1", [name]);
    if (have.rows[0]?.partitions !== partitions) throw new ValidationError(`topic ${name} exists with ${have.rows[0]?.partitions} partitions`);
    return { name, partitions };
  });
}

export async function getTopic(db: Queryable, name: string): Promise<Topic> {
  const r = await db.query<{ name: string; partitions: number }>("SELECT name, partitions FROM riff_topics WHERE name = $1", [name]);
  if (!r.rows[0]) throw new NotFound(`topic ${name}`);
  return r.rows[0];
}

// ---------------------------------------------------------------------------------------------
// Producing

export type NewRecord = { key?: string; value: unknown; partition?: number };
export type Appended = { partition: number; offset: number };
export type LogRecord = { topic: string; partition: number; offset: number; key: string | null; value: unknown; createdAt: Date };

/** FNV-1a, 32 bit. Stable across processes and releases: the same key always maps to the same partition (INV-R2). */
export function hashKey(key: string): number {
  let h = 0x811c9dc5;
  for (const b of Buffer.from(key, "utf8")) {
    h ^= b;
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return h >>> 0;
}

export const partitionFor = (key: string, partitions: number): number => hashKey(key) % partitions;

const rr = new Map<string, number>();

const isClient = (db: Pool | PoolClient): db is PoolClient => "release" in db;

/**
 * Append records to a topic. Offsets are dense per partition (INV-R1). Pass a Pool to get its own
 * transaction, or a client inside your transaction to publish atomically with your own writes
 * (rolling back leaves no records and no offset gap).
 */
export async function append(db: Pool | PoolClient, topic: string, records: NewRecord[]): Promise<Appended[]> {
  if (records.length === 0) return [];
  const run = async (tx: Queryable): Promise<Appended[]> => {
    const t = await tx.query<{ partitions: number }>("SELECT partitions FROM riff_topics WHERE name = $1", [topic]);
    if (!t.rows[0]) throw new NotFound(`topic ${topic}`);
    const n = t.rows[0].partitions;
    const byPartition = new Map<number, number[]>(); // partition -> input indexes, in input order
    records.forEach((r, i) => {
      let p: number;
      if (r.partition !== undefined) {
        if (!Number.isInteger(r.partition) || r.partition < 0 || r.partition >= n) throw new ValidationError(`partition ${r.partition} out of range`);
        p = r.partition;
      } else if (r.key !== undefined) p = partitionFor(r.key, n);
      else {
        const c = rr.get(topic) ?? Math.floor(Math.random() * n);
        rr.set(topic, c + 1);
        p = c % n;
      }
      const list = byPartition.get(p) ?? [];
      list.push(i);
      byPartition.set(p, list);
    });
    const out: Appended[] = new Array(records.length);
    for (const p of [...byPartition.keys()].sort((a, b) => a - b)) {
      const idx = byPartition.get(p) as number[];
      const r = await tx.query<{ start: string }>(
        "UPDATE riff_partitions SET next_offset = next_offset + $3 WHERE topic = $1 AND partition = $2 RETURNING next_offset - $3 AS start",
        [topic, p, idx.length],
      );
      const start = Number(r.rows[0]?.start);
      await tx.query(
        `INSERT INTO riff_records (topic, partition, "offset", key, value)
         SELECT $1, $2, $3 + (o - 1), k, v::jsonb FROM unnest($4::text[], $5::text[]) WITH ORDINALITY AS u(k, v, o)`,
        [topic, p, start, idx.map((i) => (records[i] as NewRecord).key ?? null), idx.map((i) => JSON.stringify((records[i] as NewRecord).value ?? null))],
      );
      idx.forEach((inputIndex, j) => (out[inputIndex] = { partition: p, offset: start + j }));
    }
    return out;
  };
  return isClient(db) ? run(db) : withTx(db, run);
}

// ---------------------------------------------------------------------------------------------
// Reading

export async function fetchRecords(db: Queryable, topic: string, partition: number, fromOffset: number, limit = 100): Promise<LogRecord[]> {
  const r = await db.query(
    `SELECT partition, "offset", key, value, created_at FROM riff_records
      WHERE topic = $1 AND partition = $2 AND "offset" >= $3 ORDER BY "offset" LIMIT $4`,
    [topic, partition, fromOffset, limit],
  );
  return r.rows.map((x) => ({ topic, partition: x.partition, offset: Number(x.offset), key: x.key, value: x.value, createdAt: x.created_at }));
}

export async function endOffsets(db: Queryable, topic: string): Promise<number[]> {
  const r = await db.query<{ next_offset: string }>("SELECT next_offset FROM riff_partitions WHERE topic = $1 ORDER BY partition", [topic]);
  return r.rows.map((x) => Number(x.next_offset));
}

export async function committedOffsets(db: Queryable, group: string, topic: string): Promise<number[]> {
  const t = await getTopic(db, topic);
  const r = await db.query<{ partition: number; next_offset: string }>("SELECT partition, next_offset FROM riff_commits WHERE group_id = $1 AND topic = $2", [group, topic]);
  const out = new Array<number>(t.partitions).fill(0);
  for (const x of r.rows) out[x.partition] = Number(x.next_offset);
  return out;
}

/** Records the group has not committed yet, summed over partitions. */
export async function lag(db: Queryable, group: string, topic: string): Promise<number> {
  const [ends, committed] = await Promise.all([endOffsets(db, topic), committedOffsets(db, group, topic)]);
  return ends.reduce((s, e, i) => s + (e - (committed[i] ?? 0)), 0);
}

// ---------------------------------------------------------------------------------------------
// Group coordination. All of it runs under the group row lock, so membership changes are serial.

export type Assignment = { generation: number; partitions: number[] };

async function lockGroup(tx: Queryable, group: string, topic: string): Promise<{ generation: number; session_ms: number }> {
  const g = await tx.query<{ generation: number; session_ms: number }>("SELECT generation, session_ms FROM riff_groups WHERE group_id = $1 AND topic = $2 FOR UPDATE", [group, topic]);
  if (!g.rows[0]) throw new NotFound(`group ${group} on ${topic}`);
  return g.rows[0];
}

/** Range assignment: sorted members get consecutive, near-equal runs of partitions. Pure, so it is tested alone. */
export function rangeAssign(members: string[], partitions: number): Map<string, number[]> {
  const sorted = [...members].sort();
  const out = new Map<string, number[]>(sorted.map((m) => [m, []]));
  if (sorted.length === 0) return out;
  const per = Math.floor(partitions / sorted.length);
  const extra = partitions % sorted.length;
  let next = 0;
  sorted.forEach((m, i) => {
    const count = per + (i < extra ? 1 : 0);
    const list = out.get(m) as number[];
    for (let k = 0; k < count; k++) list.push(next++);
  });
  return out;
}

/** Recompute assignments from the current member list and bump the generation. Caller holds the group lock. */
async function reassign(tx: Queryable, group: string, topic: string): Promise<number> {
  const members = (await tx.query<{ member_id: string }>("SELECT member_id FROM riff_members WHERE group_id = $1 AND topic = $2", [group, topic])).rows.map((r) => r.member_id);
  const parts = (await tx.query<{ partitions: number }>("SELECT partitions FROM riff_topics WHERE name = $1", [topic])).rows[0]?.partitions ?? 0;
  await tx.query("DELETE FROM riff_assignments WHERE group_id = $1 AND topic = $2", [group, topic]);
  for (const [m, list] of rangeAssign(members, parts)) {
    if (list.length) await tx.query("INSERT INTO riff_assignments (group_id, topic, partition, member_id) SELECT $1, $2, p, $3 FROM unnest($4::int[]) p", [group, topic, m, list]);
  }
  const g = await tx.query<{ generation: number }>("UPDATE riff_groups SET generation = generation + 1 WHERE group_id = $1 AND topic = $2 RETURNING generation", [group, topic]);
  return (g.rows[0] as { generation: number }).generation;
}

async function dropExpired(tx: Queryable, group: string, topic: string, sessionMs: number): Promise<number> {
  const r = await tx.query("DELETE FROM riff_members WHERE group_id = $1 AND topic = $2 AND last_heartbeat < now() - $3 * interval '1 millisecond'", [group, topic, sessionMs]);
  return r.rowCount ?? 0;
}

export async function joinGroup(db: Pool, group: string, topic: string, member: string, opts: { sessionMs?: number } = {}): Promise<Assignment> {
  await getTopic(db, topic);
  return withTx(db, async (tx) => {
    await tx.query("INSERT INTO riff_groups (group_id, topic, session_ms) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", [group, topic, opts.sessionMs ?? 10_000]);
    const g = await lockGroup(tx, group, topic);
    await dropExpired(tx, group, topic, g.session_ms);
    await tx.query(
      "INSERT INTO riff_members (group_id, topic, member_id) VALUES ($1, $2, $3) ON CONFLICT (group_id, topic, member_id) DO UPDATE SET last_heartbeat = now()",
      [group, topic, member],
    );
    const generation = await reassign(tx, group, topic);
    return { generation, partitions: await ownedBy(tx, group, topic, member) };
  });
}

export async function leaveGroup(db: Pool, group: string, topic: string, member: string): Promise<void> {
  await withTx(db, async (tx) => {
    const g = await tx.query("SELECT 1 FROM riff_groups WHERE group_id = $1 AND topic = $2", [group, topic]);
    if (!g.rows[0]) return;
    await lockGroup(tx, group, topic);
    const del = await tx.query("DELETE FROM riff_members WHERE group_id = $1 AND topic = $2 AND member_id = $3", [group, topic, member]);
    if (del.rowCount) await reassign(tx, group, topic);
  });
}

/** Remove members that missed their session timeout and rebalance if any were removed. Any member or operator may call it. */
export async function sweepGroup(db: Pool, group: string, topic: string): Promise<boolean> {
  return withTx(db, async (tx) => {
    const g = await lockGroup(tx, group, topic);
    if ((await dropExpired(tx, group, topic, g.session_ms)) === 0) return false;
    await reassign(tx, group, topic);
    return true;
  });
}

async function ownedBy(db: Queryable, group: string, topic: string, member: string): Promise<number[]> {
  const r = await db.query<{ partition: number }>("SELECT partition FROM riff_assignments WHERE group_id = $1 AND topic = $2 AND member_id = $3 ORDER BY partition", [group, topic, member]);
  return r.rows.map((x) => x.partition);
}

export async function getAssignment(db: Pool, group: string, topic: string, member: string): Promise<Assignment> {
  const c = await db.connect();
  try {
    await c.query("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY");
    const m = await c.query("SELECT 1 FROM riff_members WHERE group_id = $1 AND topic = $2 AND member_id = $3", [group, topic, member]);
    if (!m.rows[0]) throw new UnknownMember(member);
    const g = await c.query<{ generation: number }>("SELECT generation FROM riff_groups WHERE group_id = $1 AND topic = $2", [group, topic]);
    const partitions = await ownedBy(c, group, topic, member);
    return { generation: (g.rows[0] as { generation: number }).generation, partitions };
  } finally {
    await c.query("ROLLBACK").catch(() => undefined);
    c.release();
  }
}

/** Refresh the member's liveness, sweep dead members, and return the group's current generation. */
export async function heartbeat(db: Pool, group: string, topic: string, member: string): Promise<number> {
  const r = await db.query("UPDATE riff_members SET last_heartbeat = now() WHERE group_id = $1 AND topic = $2 AND member_id = $3", [group, topic, member]);
  if (!r.rowCount) throw new UnknownMember(member);
  await sweepGroup(db, group, topic);
  const g = await db.query<{ generation: number }>("SELECT generation FROM riff_groups WHERE group_id = $1 AND topic = $2", [group, topic]);
  const m = await db.query("SELECT 1 FROM riff_members WHERE group_id = $1 AND topic = $2 AND member_id = $3", [group, topic, member]);
  if (!m.rows[0]) throw new UnknownMember(member);
  return (g.rows[0] as { generation: number }).generation;
}

/**
 * Commit "next offset to read" per partition (INV-R5). Taking the group row FOR SHARE keeps a commit
 * from interleaving with a rebalance (which takes it FOR UPDATE): the commit either lands before the
 * new generation exists or is rejected after.
 */
export async function commitOffsets(db: Pool, group: string, topic: string, member: string, generation: number, offsets: { partition: number; nextOffset: number }[]): Promise<void> {
  await withTx(db, async (tx) => {
    const g = await tx.query<{ generation: number }>("SELECT generation FROM riff_groups WHERE group_id = $1 AND topic = $2 FOR SHARE", [group, topic]);
    if (!g.rows[0] || g.rows[0].generation !== generation) throw new StaleGeneration();
    for (const { partition, nextOffset } of offsets) {
      const own = await tx.query("SELECT 1 FROM riff_assignments WHERE group_id = $1 AND topic = $2 AND partition = $3 AND member_id = $4", [group, topic, partition, member]);
      if (!own.rows[0]) throw new StaleGeneration(`member ${member} does not hold partition ${partition}`);
      const end = await tx.query<{ next_offset: string }>("SELECT next_offset FROM riff_partitions WHERE topic = $1 AND partition = $2", [topic, partition]);
      if (nextOffset < 0 || nextOffset > Number(end.rows[0]?.next_offset)) throw new ValidationError(`offset ${nextOffset} is beyond the end of partition ${partition}`);
      await tx.query(
        `INSERT INTO riff_commits (group_id, topic, partition, next_offset, generation) VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (group_id, topic, partition) DO UPDATE
           SET next_offset = GREATEST(riff_commits.next_offset, EXCLUDED.next_offset), generation = EXCLUDED.generation, updated_at = now()`,
        [group, topic, partition, nextOffset, generation],
      );
    }
  });
}

// ---------------------------------------------------------------------------------------------
// Consumer: the client loop over the functions above

export type ConsumerOptions = { pool: Pool; group: string; topic: string; memberId?: string; sessionMs?: number };

export class Consumer {
  readonly memberId: string;
  private generation = -1;
  private owned: number[] = [];
  private position = new Map<number, number>(); // next offset to read
  private committed = new Map<number, number>();
  private joined = false;

  constructor(private readonly o: ConsumerOptions) {
    this.memberId = o.memberId ?? `m_${randomBytes(6).toString("hex")}`;
  }

  get assigned(): number[] {
    return [...this.owned];
  }
  get currentGeneration(): number {
    return this.generation;
  }

  async join(): Promise<number[]> {
    const a = await joinGroup(this.o.pool, this.o.group, this.o.topic, this.memberId, { sessionMs: this.o.sessionMs });
    this.joined = true;
    await this.adopt(a);
    return this.assigned;
  }

  private async adopt(a: Assignment): Promise<void> {
    this.generation = a.generation;
    this.owned = a.partitions;
    const all = await committedOffsets(this.o.pool, this.o.group, this.o.topic);
    this.position.clear();
    this.committed.clear();
    for (const p of this.owned) {
      this.position.set(p, all[p] ?? 0);
      this.committed.set(p, all[p] ?? 0);
    }
  }

  /** Heartbeat; if the group was rebalanced, pick up the new assignment and resume from committed offsets. */
  async heartbeat(): Promise<void> {
    if (!this.joined) throw new UnknownMember(this.memberId);
    const g = await heartbeat(this.o.pool, this.o.group, this.o.topic, this.memberId);
    if (g !== this.generation) await this.adopt(await getAssignment(this.o.pool, this.o.group, this.o.topic, this.memberId));
  }

  /** Next records from every owned partition, each partition in offset order. Advances the in-memory position only. */
  async poll(maxPerPartition = 100): Promise<LogRecord[]> {
    await this.heartbeat();
    const out: LogRecord[] = [];
    for (const p of this.owned) {
      const recs = await fetchRecords(this.o.pool, this.o.topic, p, this.position.get(p) ?? 0, maxPerPartition);
      const last = recs[recs.length - 1];
      if (last) this.position.set(p, last.offset + 1);
      out.push(...recs);
    }
    return out;
  }

  /** Commit the positions reached by poll(). Throws StaleGeneration if the group was rebalanced meanwhile (then re-poll). */
  async commit(): Promise<void> {
    const offsets = this.owned.filter((p) => (this.position.get(p) ?? 0) > (this.committed.get(p) ?? 0)).map((p) => ({ partition: p, nextOffset: this.position.get(p) as number }));
    if (offsets.length === 0) return;
    try {
      await commitOffsets(this.o.pool, this.o.group, this.o.topic, this.memberId, this.generation, offsets);
    } catch (e) {
      if (e instanceof StaleGeneration) {
        // Pick up the new assignment if we are still a member; if we were removed, heartbeat() will say so (UnknownMember).
        try {
          await this.adopt(await getAssignment(this.o.pool, this.o.group, this.o.topic, this.memberId));
        } catch (x) {
          if (!(x instanceof UnknownMember)) throw x;
          this.owned = [];
        }
      }
      throw e;
    }
    for (const x of offsets) this.committed.set(x.partition, x.nextOffset);
  }

  async leave(): Promise<void> {
    if (!this.joined) return;
    this.joined = false;
    await leaveGroup(this.o.pool, this.o.group, this.o.topic, this.memberId);
    this.owned = [];
  }
}
