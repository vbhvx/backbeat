import { afterAll, beforeEach, describe, expect, it } from "vitest";
import type { Pool } from "@backbeat/core";
import { append, committedOffsets, Consumer, createTopic, lag, type LogRecord } from "../src/index.js";
import { freshPool, sleep } from "./helpers.js";

let pool: Pool;
beforeEach(async () => {
  pool?.end().catch(() => undefined);
  pool = await freshPool();
});
afterAll(async () => pool?.end());

const drain = async (c: Consumer): Promise<LogRecord[]> => {
  const all: LogRecord[] = [];
  for (;;) {
    const r = await c.poll(10);
    if (r.length === 0) return all;
    all.push(...r);
  }
};

describe("consumer groups", () => {
  it("a lone consumer reads every partition in offset order", async () => {
    await createTopic(pool, "t", 3);
    await append(pool, "t", [...Array(90).keys()].map((i) => ({ key: `k${i % 7}`, value: i })));
    const c = new Consumer({ pool, group: "g", topic: "t" });
    expect(await c.join()).toEqual([0, 1, 2]);
    const recs = await drain(c);
    expect(recs).toHaveLength(90);
    for (let p = 0; p < 3; p++) {
      const offs = recs.filter((r) => r.partition === p).map((r) => r.offset);
      expect(offs).toEqual([...offs.keys()]);
    }
    // per-key order: values for one key are increasing
    for (let k = 0; k < 7; k++) {
      const vals = recs.filter((r) => r.key === `k${k}`).map((r) => r.value as number);
      expect([...vals].sort((a, b) => a - b)).toEqual(vals);
    }
  });

  it("poll without commit does not move the committed offset; lag reflects commits", async () => {
    await createTopic(pool, "t", 1);
    await append(pool, "t", [...Array(10).keys()].map((i) => ({ value: i })));
    const c = new Consumer({ pool, group: "g", topic: "t" });
    await c.join();
    await c.poll(4);
    expect(await lag(pool, "g", "t")).toBe(10);
    await c.commit();
    expect(await committedOffsets(pool, "g", "t")).toEqual([4]);
    expect(await lag(pool, "g", "t")).toBe(6);
  });

  it("resumes after restart: committed records are not redelivered, uncommitted ones are", async () => {
    await createTopic(pool, "t", 2);
    await append(pool, "t", [...Array(60).keys()].map((i) => ({ partition: i % 2, value: i })));
    const a = new Consumer({ pool, group: "g", topic: "t", memberId: "a", sessionMs: 300 });
    await a.join();
    const first = await a.poll(10); // 20 records, 10 per partition
    expect(first).toHaveLength(20);
    await a.commit();
    const second = await a.poll(5); // read 10 more, never committed: process "crashes" here
    expect(second).toHaveLength(10);
    // restart: a brand new process object, same group, no leave() (a crash)
    await sleep(450); // a's session times out; a crash is only noticed by the missing heartbeats
    const b = new Consumer({ pool, group: "g", topic: "t", memberId: "b" });
    await b.join();
    const rest = await drain(b);
    // exactly the 40 records after the commit: the 10 uncommitted ones are delivered again, nothing before the commit
    expect(rest).toHaveLength(40);
    expect(rest.map((r) => r.value as number).sort((x, y) => x - y)).toEqual([...Array(60).keys()].slice(20));
    const seen = new Set([...first, ...rest].map((r) => r.value));
    expect(seen.size).toBe(60); // at-least-once: nothing lost
  });

  it("after a clean leave and commit, the next consumer starts exactly at the end", async () => {
    await createTopic(pool, "t", 1);
    await append(pool, "t", [{ value: 1 }, { value: 2 }]);
    const a = new Consumer({ pool, group: "g", topic: "t" });
    await a.join();
    await a.poll();
    await a.commit();
    await a.leave();
    await append(pool, "t", [{ value: 3 }]);
    const b = new Consumer({ pool, group: "g", topic: "t" });
    await b.join();
    expect((await b.poll()).map((r) => r.value)).toEqual([3]);
  });

  it("two groups read the same log independently (INV-R7)", async () => {
    await createTopic(pool, "t", 2);
    await append(pool, "t", [...Array(20).keys()].map((i) => ({ value: i })));
    const g1 = new Consumer({ pool, group: "g1", topic: "t" });
    const g2 = new Consumer({ pool, group: "g2", topic: "t" });
    await g1.join();
    await g2.join();
    expect(await drain(g1)).toHaveLength(20);
    await g1.commit();
    expect(await lag(pool, "g1", "t")).toBe(0);
    expect(await lag(pool, "g2", "t")).toBe(20);
    expect(await drain(g2)).toHaveLength(20);
  });

  it("a commit past the end of the log is refused and commits never move backward", async () => {
    await createTopic(pool, "t", 1);
    await append(pool, "t", [{ value: 1 }, { value: 2 }]);
    const c = new Consumer({ pool, group: "g", topic: "t" });
    await c.join();
    const { commitOffsets } = await import("../src/index.js");
    await expect(commitOffsets(pool, "g", "t", c.memberId, c.currentGeneration, [{ partition: 0, nextOffset: 3 }])).rejects.toThrow(/beyond the end/);
    await commitOffsets(pool, "g", "t", c.memberId, c.currentGeneration, [{ partition: 0, nextOffset: 2 }]);
    await commitOffsets(pool, "g", "t", c.memberId, c.currentGeneration, [{ partition: 0, nextOffset: 1 }]);
    expect(await committedOffsets(pool, "g", "t")).toEqual([2]);
  });

  it("consuming while producing sees everything exactly in order", async () => {
    await createTopic(pool, "t", 2);
    const c = new Consumer({ pool, group: "g", topic: "t" });
    await c.join();
    let produced = 0;
    const got: LogRecord[] = [];
    while (got.length < 100) {
      if (produced < 100) {
        await append(pool, "t", [{ partition: produced % 2, value: produced }, { partition: produced % 2, value: produced + 1000 }]);
        produced += 2;
      }
      got.push(...(await c.poll(7)));
      await c.commit();
      if (produced >= 100 && got.length >= 100) break;
    }
    for (const p of [0, 1]) {
      const offs = got.filter((r) => r.partition === p).map((r) => r.offset);
      expect(offs).toEqual([...offs.keys()]);
    }
  });
});
