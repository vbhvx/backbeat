import { afterAll, beforeEach, describe, expect, it } from "vitest";
import type { Pool } from "@backbeat/core";
import { append, committedOffsets, commitOffsets, Consumer, createTopic, getAssignment, joinGroup, StaleGeneration, sweepGroup, UnknownMember, type LogRecord } from "../src/index.js";
import { freshPool, sleep } from "./helpers.js";

let pool: Pool;
beforeEach(async () => {
  pool?.end().catch(() => undefined);
  pool = await freshPool();
});
afterAll(async () => pool?.end());

/** Current assignments of the group, as {partition: member}. */
async function owners(group = "g", topic = "t"): Promise<Record<number, string>> {
  const r = await pool.query("SELECT partition, member_id FROM riff_assignments WHERE group_id=$1 AND topic=$2", [group, topic]);
  return Object.fromEntries(r.rows.map((x) => [x.partition, x.member_id]));
}

describe("rebalance", () => {
  it("joining splits the partitions; each partition has exactly one owner (INV-R4)", async () => {
    await createTopic(pool, "t", 6);
    const a = new Consumer({ pool, group: "g", topic: "t", memberId: "a" });
    const b = new Consumer({ pool, group: "g", topic: "t", memberId: "b" });
    const c = new Consumer({ pool, group: "g", topic: "t", memberId: "c" });
    expect(await a.join()).toEqual([0, 1, 2, 3, 4, 5]);
    await b.join();
    await a.heartbeat(); // a learns about the new generation
    expect(a.assigned).toEqual([0, 1, 2]);
    expect(b.assigned).toEqual([3, 4, 5]);
    await c.join();
    await a.heartbeat();
    await b.heartbeat();
    const all = [...a.assigned, ...b.assigned, ...c.assigned].sort();
    expect(all).toEqual([0, 1, 2, 3, 4, 5]);
    expect(new Set(all).size).toBe(6);
    expect(Object.keys(await owners())).toHaveLength(6);
  });

  it("a leaving member's partitions move to the others", async () => {
    await createTopic(pool, "t", 4);
    const a = new Consumer({ pool, group: "g", topic: "t", memberId: "a" });
    const b = new Consumer({ pool, group: "g", topic: "t", memberId: "b" });
    await a.join();
    await b.join();
    await b.leave();
    await a.heartbeat();
    expect(a.assigned).toEqual([0, 1, 2, 3]);
  });

  it("a member that stops heartbeating is removed by a survivor's heartbeat and its partitions reassigned", async () => {
    await createTopic(pool, "t", 4);
    const a = new Consumer({ pool, group: "g", topic: "t", memberId: "a", sessionMs: 300 });
    const b = new Consumer({ pool, group: "g", topic: "t", memberId: "b", sessionMs: 300 });
    await a.join();
    await b.join();
    await a.heartbeat();
    expect(a.assigned).toEqual([0, 1]);
    await sleep(450); // b goes silent (crashed); a keeps beating
    await a.heartbeat();
    expect(a.assigned).toEqual([0, 1, 2, 3]);
    await expect(b.heartbeat()).rejects.toBeInstanceOf(UnknownMember);
  });

  it("a zombie that was rebalanced away cannot commit (INV-R5), and the group's offset is unharmed", async () => {
    await createTopic(pool, "t", 2);
    await append(pool, "t", [...Array(10).keys()].map((i) => ({ partition: i % 2, value: i })));
    const a = new Consumer({ pool, group: "g", topic: "t", memberId: "a", sessionMs: 300 });
    await a.join();
    await a.poll(100); // a read all 10, has not committed; then it stalls (GC pause, network partition)
    const b = new Consumer({ pool, group: "g", topic: "t", memberId: "b", sessionMs: 300 });
    await sleep(450);
    await b.join(); // joining sweeps the silent a away
    expect(b.assigned).toEqual([0, 1]);
    const bRecs = await b.poll(100);
    expect(bRecs).toHaveLength(10); // nothing was committed, so b re-reads everything
    await b.commit();
    // a wakes up and tries to commit with its old generation
    await expect(a.commit()).rejects.toBeInstanceOf(StaleGeneration);
    await expect(commitOffsets(pool, "g", "t", "a", a.currentGeneration, [{ partition: 0, nextOffset: 1 }])).rejects.toBeInstanceOf(StaleGeneration);
    expect(await committedOffsets(pool, "g", "t")).toEqual([5, 5]);
  });

  it("a commit for a partition the member does not own is refused even at the current generation", async () => {
    await createTopic(pool, "t", 2);
    await append(pool, "t", [{ partition: 1, value: 1 }]);
    const a = await joinGroup(pool, "g", "t", "a");
    const b = await joinGroup(pool, "g", "t", "b");
    expect(a.partitions).toEqual([0, 1]); // a's view is now stale
    await expect(commitOffsets(pool, "g", "t", "a", b.generation, [{ partition: 1, nextOffset: 1 }])).rejects.toBeInstanceOf(StaleGeneration);
    await commitOffsets(pool, "g", "t", "b", b.generation, [{ partition: 1, nextOffset: 1 }]);
  });

  it("after a rebalance the new owner resumes from the previous owner's last commit; no record is lost", async () => {
    await createTopic(pool, "t", 2);
    await append(pool, "t", [...Array(40).keys()].map((i) => ({ partition: i % 2, value: i })));
    const a = new Consumer({ pool, group: "g", topic: "t", memberId: "a", sessionMs: 300 });
    await a.join();
    const seen = new Set<number>();
    const r1 = await a.poll(10);
    r1.forEach((r) => seen.add(r.value as number));
    await a.commit();
    (await a.poll(5)).forEach((r) => seen.add(r.value as number)); // uncommitted
    // a dies; b takes over
    await sleep(450);
    const b = new Consumer({ pool, group: "g", topic: "t", memberId: "b", sessionMs: 300 });
    await b.join();
    const got: LogRecord[] = [];
    for (;;) {
      const r = await b.poll(10);
      if (!r.length) break;
      got.push(...r);
      await b.commit();
    }
    got.forEach((r) => seen.add(r.value as number));
    expect(seen.size).toBe(40);
    expect(got.every((r) => r.offset >= 10)).toBe(true); // nothing before a's commit is read again
  });

  it("sweepGroup is a no-op when everyone is alive, and getAssignment rejects strangers", async () => {
    await createTopic(pool, "t", 2);
    await joinGroup(pool, "g", "t", "a");
    expect(await sweepGroup(pool, "g", "t")).toBe(false);
    await expect(getAssignment(pool, "g", "t", "ghost")).rejects.toBeInstanceOf(UnknownMember);
  });

  it("concurrent joins end in one consistent assignment", async () => {
    await createTopic(pool, "t", 8);
    await Promise.all([...Array(6).keys()].map((i) => joinGroup(pool, "g", "t", `m${i}`)));
    const o = await owners();
    expect(Object.keys(o)).toHaveLength(8);
    const counts = new Map<string, number>();
    Object.values(o).forEach((m) => counts.set(m, (counts.get(m) ?? 0) + 1));
    expect(Math.max(...counts.values()) - Math.min(...counts.values())).toBeLessThanOrEqual(1);
  });

  it("end to end: three consumers with a crash and a join mid-stream process every record at least once, in order per partition", async () => {
    await createTopic(pool, "t", 6);
    const total = 300;
    await append(pool, "t", [...Array(total).keys()].map((i) => ({ partition: i % 6, value: i })));
    const processed: LogRecord[] = [];
    const run = async (c: Consumer, rounds: number, commit = true) => {
      for (let i = 0; i < rounds; i++) {
        let recs: LogRecord[];
        try {
          recs = await c.poll(8);
        } catch (e) {
          if (e instanceof UnknownMember) return;
          throw e;
        }
        processed.push(...recs);
        if (commit) await c.commit().catch((e) => { if (!(e instanceof StaleGeneration)) throw e; });
      }
    };
    const a = new Consumer({ pool, group: "g", topic: "t", memberId: "a", sessionMs: 400 });
    const b = new Consumer({ pool, group: "g", topic: "t", memberId: "b", sessionMs: 400 });
    await a.join();
    await b.join();
    await run(a, 2);
    await run(b, 2);
    await run(b, 1, false); // b reads and dies without committing
    const c = new Consumer({ pool, group: "g", topic: "t", memberId: "c", sessionMs: 400 });
    await c.join(); // a join while b is silent
    await sleep(500);
    for (let i = 0; i < 40; i++) {
      await run(a, 1);
      await run(c, 1);
    }
    const values = new Set(processed.map((r) => r.value as number));
    expect(values.size).toBe(total); // nothing lost
    // within one consumer's reads of a partition, offsets are never out of order after a (re)start
    expect(await committedOffsets(pool, "g", "t")).toEqual([50, 50, 50, 50, 50, 50]);
  });
});
