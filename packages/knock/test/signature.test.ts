import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { computeSignature, newSecret, signedHeaders, verifyWebhook } from "../src/index.js";

const secret = "whsec_test_secret_that_is_long_enough_000";
const body = JSON.stringify({ id: "evt_1", type: "payment.succeeded", created_at: "2026-12-09T00:00:00.000Z", data: { amount: 1250 } });
const NOW = 1_765_280_000;
const headers = (over: Record<string, string> = {}, t = NOW, b = body, s = secret) => ({ ...signedHeaders(s, "evt_1", b, t), ...over });

describe("INV-10/INV-11 webhook signatures", () => {
  it("accepts a correctly signed, fresh request and returns the parsed event", () => {
    const r = verifyWebhook({ secret, rawBody: body, headers: headers(), now: NOW + 10 });
    expect(r.ok).toBe(true);
    if (r.ok) {
      expect(r.eventId).toBe("evt_1");
      expect(r.event.data).toEqual({ amount: 1250 });
    }
  });

  it("the signature is HMAC-SHA256 over '<t>.<raw body>' in hex", async () => {
    const { createHmac } = await import("node:crypto");
    expect(computeSignature(secret, body, NOW)).toBe(createHmac("sha256", secret).update(`${NOW}.${body}`).digest("hex"));
    expect(headers()["Knock-Signature"]).toBe(`t=${NOW},v1=${computeSignature(secret, body, NOW)}`);
  });

  it("rejects a forged request (signed with another secret)", () => {
    expect(verifyWebhook({ secret, rawBody: body, headers: headers({}, NOW, body, newSecret()), now: NOW })).toEqual({ ok: false, reason: "bad_signature" });
  });

  it("rejects a tampered body", () => {
    const tampered = body.replace("1250", "9999");
    expect(verifyWebhook({ secret, rawBody: tampered, headers: headers(), now: NOW })).toEqual({ ok: false, reason: "bad_signature" });
  });

  it("rejects a re-timestamped (replayed) request: the signed t and the header must match, and t is signed", () => {
    // Attacker captures a valid request and updates the timestamp to make it look fresh.
    const old = headers({}, NOW - 3600);
    const bumped = { ...old, "Knock-Signature": old["Knock-Signature"]!.replace(`t=${NOW - 3600}`, `t=${NOW}`), "Knock-Timestamp": String(NOW) };
    expect(verifyWebhook({ secret, rawBody: body, headers: bumped, now: NOW })).toEqual({ ok: false, reason: "bad_signature" });
    expect(verifyWebhook({ secret, rawBody: body, headers: { ...old, "Knock-Timestamp": String(NOW) }, now: NOW })).toEqual({ ok: false, reason: "timestamp_mismatch" });
  });

  it("rejects a stale request even when the signature is valid", () => {
    expect(verifyWebhook({ secret, rawBody: body, headers: headers({}, NOW - 301), now: NOW })).toEqual({ ok: false, reason: "stale_timestamp" });
    expect(verifyWebhook({ secret, rawBody: body, headers: headers({}, NOW - 300), now: NOW }).ok).toBe(true); // boundary is inclusive
    expect(verifyWebhook({ secret, rawBody: body, headers: headers({}, NOW - 61), now: NOW, toleranceSec: 60 })).toEqual({ ok: false, reason: "stale_timestamp" });
  });

  it("rejects a request from the future", () => {
    expect(verifyWebhook({ secret, rawBody: body, headers: headers({}, NOW + 301), now: NOW })).toEqual({ ok: false, reason: "future_timestamp" });
  });

  it("rejects missing and malformed headers", () => {
    const h = headers();
    const without = (k: string) => Object.fromEntries(Object.entries(h).filter(([x]) => x !== k));
    expect(verifyWebhook({ secret, rawBody: body, headers: without("Knock-Signature"), now: NOW })).toEqual({ ok: false, reason: "missing_signature" });
    expect(verifyWebhook({ secret, rawBody: body, headers: without("Knock-Timestamp"), now: NOW })).toEqual({ ok: false, reason: "missing_timestamp" });
    expect(verifyWebhook({ secret, rawBody: body, headers: without("Knock-Event-Id"), now: NOW })).toEqual({ ok: false, reason: "missing_event_id" });
    for (const bad of ["garbage", "t=abc,v1=00", `t=${NOW}`, "v1=abcd", `t=${NOW},v1=`, "=x"])
      expect(verifyWebhook({ secret, rawBody: body, headers: { ...h, "Knock-Signature": bad }, now: NOW }).ok).toBe(false);
  });

  it("rejects an event id header that disagrees with the signed body", () => {
    expect(verifyWebhook({ secret, rawBody: body, headers: headers({ "Knock-Event-Id": "evt_other" }), now: NOW })).toEqual({ ok: false, reason: "event_id_mismatch" });
  });

  it("supports secret rotation: any listed secret may match", () => {
    expect(verifyWebhook({ secret: [newSecret(), secret], rawBody: body, headers: headers(), now: NOW }).ok).toBe(true);
  });

  it("accepts Headers objects and lowercase keys", () => {
    const lower = Object.fromEntries(Object.entries(headers()).map(([k, v]) => [k.toLowerCase(), v]));
    expect(verifyWebhook({ secret, rawBody: Buffer.from(body), headers: new Headers(lower), now: NOW }).ok).toBe(true);
  });

  it("property: sign then verify round-trips for any secret, body and time; any change to the body breaks it", () => {
    fc.assert(
      fc.property(
        fc.string({ minLength: 32, maxLength: 80 }),
        fc.jsonValue(),
        fc.integer({ min: 1_000_000_000, max: 4_000_000_000 }),
        fc.nat(),
        (s, data, t, pos) => {
          const b = JSON.stringify({ id: "evt_p", type: "x", created_at: "c", data });
          const h = signedHeaders(s, "evt_p", b, t);
          expect(verifyWebhook({ secret: s, rawBody: b, headers: h, now: t }).ok).toBe(true);
          const i = pos % b.length;
          const flipped = b.slice(0, i) + String.fromCharCode(b.charCodeAt(i) ^ 1) + b.slice(i + 1);
          expect(verifyWebhook({ secret: s, rawBody: flipped, headers: h, now: t })).toEqual({ ok: false, reason: "bad_signature" });
        },
      ),
      { numRuns: 500 },
    );
  });

  it("property: freshness is exactly |now - t| <= tolerance", () => {
    fc.assert(
      fc.property(fc.integer({ min: -2000, max: 2000 }), fc.integer({ min: 1, max: 1000 }), (skew, tol) => {
        const r = verifyWebhook({ secret, rawBody: body, headers: headers({}, NOW + skew), now: NOW, toleranceSec: tol });
        if (Math.abs(skew) <= tol) expect(r.ok).toBe(true);
        else expect(r).toEqual({ ok: false, reason: skew < 0 ? "stale_timestamp" : "future_timestamp" });
      }),
    );
  });

  it("new secrets are 32 random bytes", () => {
    const a = newSecret();
    expect(a).toMatch(/^whsec_[A-Za-z0-9_-]{43}$/);
    expect(a).not.toBe(newSecret());
  });
});
