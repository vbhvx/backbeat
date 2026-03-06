import fc from "fast-check";
import { afterAll, beforeEach, describe, expect, it } from "vitest";
import { withTx, type Pool } from "@backbeat/core";
import { append, createTopic, endOffsets, fetchRecords, hashKey, partitionFor, rangeAssign } from "../src/index.js";
import { freshPool } from "./helpers.js";

let pool: Pool;
beforeEach(async () => {
  pool?.end().catch(() => undefined);
  pool = await freshPool();
});
afterAll(async () => pool?.end());

describe("topics", () => {
  it("createTopic is idempotent for the same count and rejects a different one", async () => {
    await createTopic(pool, "t", 3);
    await createTopic(pool, "t", 3);
    await expect(createTopic(pool, "t", 4)).rejects.toThrow(/exists with 3/);
    await expect(createTopic(pool, "bad", 0)).rejects.toThrow(/partitions/);
    expect((await pool.query("SELECT count(*)::int n FROM riff_partitions WHERE topic='t'")).rows[0].n).toBe(3);
  });
  it("appending to an unknown topic fails", async () => {
    await expect(append(pool, "nope", [{ value: 1 }])).rejects.toThrow(/not found/);
  });
});

describe("append: ordering and dense offsets (INV-R1, INV-R2)", () => {
  it("a single producer's records are read back in order with offsets 0..n-1", async () => {
    await createTopic(pool, "t", 1);
    for (let i = 0; i < 50; i++) await append(pool, "t", [{ value: { i } }]);
    const recs = await fetchRecords(pool, "t", 0, 0, 1000);
    expect(recs.map((r) => r.offset)).toEqual([...Array(50).keys()]);
    expect(recs.map((r) => (r.value as { i: number }).i)).toEqual([...Array(50).keys()]);
  });

  it("a batch gets consecutive offsets in input order, per partition", async () => {
    await createTopic(pool, "t", 4);
    const res = await append(pool, "t", [...Array(40).keys()].map((i) => ({ key: `k${i % 5}`, value: i })));
    for (let p = 0; p < 4; p++) {
      const mine = res.map((r, i) => ({ ...r, i })).filter((r) => r.partition === p);
      expect(mine.map((r) => r.offset)).toEqual(mine.map((_, j) => j));
    }
  });

  it("the same key always lands in one partition, in producer order", async () => {
    await createTopic(pool, "t", 8);
    const keys = ["alice", "bob", "carol", "dave"];
    for (let i = 0; i < 40; i++) await append(pool, "t", [{ key: keys[i % 4], value: i }]);
    for (const k of keys) {
      const p = partitionFor(k, 8);
      const recs = (await fetchRecords(pool, "t", p, 0, 1000)).filter((r) => r.key === k);
      expect(recs).toHaveLength(10);
      const vals = recs.map((r) => r.value as number);
      expect([...vals].sort((a, b) => a - b)).toEqual(vals);
    }
    // and no other partition holds the key
    for (let p = 0; p < 8; p++) if (p !== partitionFor("alice", 8)) expect((await fetchRecords(pool, "t", p, 0, 1000)).some((r) => r.key === "alice")).toBe(false);
  });

  it("12 concurrent producers x 25 records: offsets are dense and each producer's order is kept", async () => {
    await createTopic(pool, "t", 3);
    await Promise.all(
      [...Array(12).keys()].map(async (prod) => {
        for (let seq = 0; seq < 25; seq++) await append(pool, "t", [{ partition: prod % 3, value: { prod, seq } }]);
      }),
    );
    const ends = await endOffsets(pool, "t");
    expect(ends).toEqual([100, 100, 100]);
    for (let p = 0; p < 3; p++) {
      const recs = await fetchRecords(pool, "t", p, 0, 1000);
      expect(recs.map((r) => r.offset)).toEqual([...Array(100).keys()]);
      const last = new Map<number, number>();
      for (const r of recs) {
        const { prod, seq } = r.value as { prod: number; seq: number };
        expect(seq).toBe((last.get(prod) ?? -1) + 1); // per-producer order, no loss, no duplicate
        last.set(prod, seq);
      }
    }
  });

  it("a rolled-back append leaves no record and no gap", async () => {
    await createTopic(pool, "t", 1);
    await append(pool, "t", [{ value: "a" }]);
    await expect(
      withTx(pool, async (tx) => {
        await append(tx, "t", [{ value: "lost1" }, { value: "lost2" }]);
        throw new Error("caller aborts");
      }),
    ).rejects.toThrow("caller aborts");
    await append(pool, "t", [{ value: "b" }]);
    const recs = await fetchRecords(pool, "t", 0, 0, 10);
    expect(recs.map((r) => [r.offset, r.value])).toEqual([[0, "a"], [1, "b"]]);
  });

  it("committed with the caller's transaction when it commits", async () => {
    await createTopic(pool, "t", 1);
    await withTx(pool, async (tx) => {
      await append(tx, "t", [{ value: 1 }]);
    });
    expect(await endOffsets(pool, "t")).toEqual([1]);
  });

  it("records are append-only: update and delete are refused", async () => {
    await createTopic(pool, "t", 1);
    await append(pool, "t", [{ value: 1 }]);
    await expect(pool.query("UPDATE riff_records SET value = '2'")).rejects.toThrow(/append-only/);
    await expect(pool.query("DELETE FROM riff_records")).rejects.toThrow(/append-only/);
  });

  it("rejects an out-of-range explicit partition", async () => {
    await createTopic(pool, "t", 2);
    await expect(append(pool, "t", [{ value: 1, partition: 2 }])).rejects.toThrow(/out of range/);
  });

  it("keyless records spread over all partitions", async () => {
    await createTopic(pool, "t", 4);
    await append(pool, "t", [...Array(40).keys()].map((i) => ({ value: i })));
    expect((await endOffsets(pool, "t")).every((n) => n === 10)).toBe(true);
  });
});

describe("pure helpers", () => {
  it("hashKey is stable (pinned values)", () => {
    expect(hashKey("")).toBe(0x811c9dc5);
    expect(hashKey("a")).toBe(0xe40c292c);
  });
  it("property: rangeAssign covers every partition exactly once, evenly", () => {
    fc.assert(
      fc.property(fc.uniqueArray(fc.string({ minLength: 1, maxLength: 6 }), { minLength: 1, maxLength: 12 }), fc.integer({ min: 1, max: 64 }), (members, parts) => {
        const a = rangeAssign(members, parts);
        const all = [...a.values()].flat().sort((x, y) => x - y);
        expect(all).toEqual([...Array(parts).keys()]);
        const sizes = [...a.values()].map((l) => l.length);
        expect(Math.max(...sizes) - Math.min(...sizes)).toBeLessThanOrEqual(1);
      }),
    );
  });
});
