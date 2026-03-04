import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";

/**
 * The webhook contract (INV-10, INV-11). Shared by Knock (sender) and any receiver, including the
 * Mini Payments Rail capstone.
 *
 *   Knock-Event-Id:  evt_...                  stable across retries and replays
 *   Knock-Timestamp: <unix seconds>           time of this attempt
 *   Knock-Signature: t=<unix>,v1=<hex>        v1 = HMAC-SHA256(secret, "<t>.<raw body>")
 *
 * Several v1= entries may appear (secret rotation); any one matching is enough.
 */
export const HEADER_EVENT_ID = "knock-event-id";
export const HEADER_TIMESTAMP = "knock-timestamp";
export const HEADER_SIGNATURE = "knock-signature";
export const DEFAULT_TOLERANCE_SEC = 300;

export function newSecret(): string {
  return `whsec_${randomBytes(32).toString("base64url")}`;
}

export function computeSignature(secret: string, body: string | Buffer, t: number): string {
  return createHmac("sha256", secret).update(`${t}.`).update(body).digest("hex");
}

export function signatureHeader(secret: string, body: string | Buffer, t: number): string {
  return `t=${t},v1=${computeSignature(secret, body, t)}`;
}

/** Headers for one attempt. */
export function signedHeaders(secret: string, eventId: string, body: string, t: number, attempt = 1): Record<string, string> {
  return {
    "content-type": "application/json",
    "user-agent": "Knock-Webhooks/0.1",
    "Knock-Event-Id": eventId,
    "Knock-Timestamp": String(t),
    "Knock-Signature": signatureHeader(secret, body, t),
    "Knock-Delivery-Attempt": String(attempt),
  };
}

export type VerifyFailure =
  | "missing_signature"
  | "malformed_signature"
  | "missing_timestamp"
  | "timestamp_mismatch"
  | "stale_timestamp"
  | "future_timestamp"
  | "bad_signature"
  | "missing_event_id"
  | "event_id_mismatch"
  | "malformed_body";

export type VerifyResult =
  | { ok: true; eventId: string; timestamp: number; event: { id: string; type: string; created_at: string; data: unknown } }
  | { ok: false; reason: VerifyFailure };

export type HeaderBag = Headers | Record<string, string | string[] | undefined>;

function header(h: HeaderBag, name: string): string | undefined {
  if (typeof (h as Headers).get === "function") return (h as Headers).get(name) ?? undefined;
  const rec = h as Record<string, string | string[] | undefined>;
  const key = Object.keys(rec).find((k) => k.toLowerCase() === name);
  const v = key === undefined ? undefined : rec[key];
  return Array.isArray(v) ? v[0] : v;
}

function hexEqual(a: string, b: string): boolean {
  if (!/^[0-9a-f]{64}$/.test(a) || !/^[0-9a-f]{64}$/.test(b)) return false;
  return timingSafeEqual(Buffer.from(a, "hex"), Buffer.from(b, "hex"));
}

/**
 * Verify a webhook against its RAW body bytes, before parsing it (INV-11). Pass every currently
 * valid secret during a rotation. `now` is unix seconds (injectable for tests).
 */
export function verifyWebhook(opts: {
  secret: string | string[];
  rawBody: string | Buffer;
  headers: HeaderBag;
  toleranceSec?: number;
  now?: number;
}): VerifyResult {
  const sig = header(opts.headers, HEADER_SIGNATURE);
  if (!sig) return { ok: false, reason: "missing_signature" };
  const parts = sig.split(",").map((p) => p.trim());
  let t: number | undefined;
  const v1: string[] = [];
  for (const p of parts) {
    const eq = p.indexOf("=");
    if (eq < 1) return { ok: false, reason: "malformed_signature" };
    const k = p.slice(0, eq);
    const v = p.slice(eq + 1);
    if (k === "t") {
      if (!/^\d{1,12}$/.test(v)) return { ok: false, reason: "malformed_signature" };
      t = Number(v);
    } else if (k === "v1") v1.push(v.toLowerCase());
  }
  if (t === undefined || v1.length === 0) return { ok: false, reason: "malformed_signature" };
  const tsHeader = header(opts.headers, HEADER_TIMESTAMP);
  if (!tsHeader) return { ok: false, reason: "missing_timestamp" };
  if (tsHeader !== String(t)) return { ok: false, reason: "timestamp_mismatch" };

  // Check the signature before the clock, so a forged request learns nothing from the timestamp.
  const secrets = Array.isArray(opts.secret) ? opts.secret : [opts.secret];
  let matched = false;
  for (const s of secrets) {
    const expected = computeSignature(s, opts.rawBody, t);
    for (const candidate of v1) if (hexEqual(expected, candidate)) matched = true; // no early exit
  }
  if (!matched) return { ok: false, reason: "bad_signature" };

  const now = opts.now ?? Math.floor(Date.now() / 1000);
  const tol = opts.toleranceSec ?? DEFAULT_TOLERANCE_SEC;
  if (now - t > tol) return { ok: false, reason: "stale_timestamp" };
  if (t - now > tol) return { ok: false, reason: "future_timestamp" };

  const eventId = header(opts.headers, HEADER_EVENT_ID);
  if (!eventId) return { ok: false, reason: "missing_event_id" };
  let event: { id: string; type: string; created_at: string; data: unknown };
  try {
    event = JSON.parse(typeof opts.rawBody === "string" ? opts.rawBody : opts.rawBody.toString("utf8"));
  } catch {
    return { ok: false, reason: "malformed_body" };
  }
  // The id header is not signed; the body is. Trust the body, and refuse a header that disagrees.
  if (!event || typeof event !== "object" || event.id !== eventId) return { ok: false, reason: "event_id_mismatch" };
  return { ok: true, eventId, timestamp: t, event };
}
