/**
 * Retry delays (INV-4). Pure functions; the randomness is injected so tests can pin it.
 *
 *   exponential: d = min(capMs, baseMs * 2^(attempt-1))
 *   fixed:       d = min(capMs, baseMs)
 *   jitter none:  d
 *   jitter full:  uniform in [0, d]          (spreads a retry storm the most)
 *   jitter equal: d/2 + uniform in [0, d/2]  (keeps a floor of d/2)
 */
export type BackoffPolicy = {
  kind: "exponential" | "fixed";
  baseMs: number;
  capMs: number;
  jitter: "none" | "full" | "equal";
};

export const DEFAULT_BACKOFF: BackoffPolicy = { kind: "exponential", baseMs: 1000, capMs: 300_000, jitter: "full" };

/** The delay before jitter for the retry that follows failed attempt `attempt` (1-based). */
export function backoffCeiling(policy: BackoffPolicy, attempt: number): number {
  if (!Number.isInteger(attempt) || attempt < 1) throw new RangeError(`attempt must be an integer >= 1, got ${attempt}`);
  const base = Math.max(0, policy.baseMs);
  const cap = Math.max(0, policy.capMs);
  if (policy.kind === "fixed") return Math.min(cap, base);
  // 2^(attempt-1) overflows to Infinity for large attempts; min() keeps it at the cap.
  return Math.min(cap, base * 2 ** Math.min(attempt - 1, 1023));
}

/** The delay in whole milliseconds. `rng` returns a number in [0, 1). */
export function backoffDelay(policy: BackoffPolicy, attempt: number, rng: () => number = Math.random): number {
  const d = backoffCeiling(policy, attempt);
  const r = Math.min(Math.max(rng(), 0), 1);
  switch (policy.jitter) {
    case "none":
      return Math.floor(d);
    case "full":
      return Math.floor(d * r);
    case "equal":
      return Math.floor(d / 2 + (d / 2) * r);
  }
}

export function parseBackoff(v: unknown): BackoffPolicy {
  const p = (v ?? {}) as Partial<BackoffPolicy>;
  return {
    kind: p.kind === "fixed" ? "fixed" : "exponential",
    baseMs: Number.isFinite(p.baseMs) ? Number(p.baseMs) : DEFAULT_BACKOFF.baseMs,
    capMs: Number.isFinite(p.capMs) ? Number(p.capMs) : DEFAULT_BACKOFF.capMs,
    jitter: p.jitter === "none" || p.jitter === "equal" ? p.jitter : p.jitter === "full" ? "full" : DEFAULT_BACKOFF.jitter,
  };
}
