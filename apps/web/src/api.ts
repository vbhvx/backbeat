// Thin client for the /v1 API. The operator token lives in sessionStorage only.
const KEY = "backbeat.token";

export function getToken(): string {
  try {
    return sessionStorage.getItem(KEY) ?? "";
  } catch {
    return "";
  }
}
export function setToken(t: string): void {
  try {
    if (t) sessionStorage.setItem(KEY, t);
    else sessionStorage.removeItem(KEY);
  } catch {
    /* storage blocked: the token lasts for this page only */
  }
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
  ) {
    super(message);
  }
}

export async function api<T>(path: string, init: { method?: string; body?: unknown } = {}): Promise<T> {
  const headers: Record<string, string> = {};
  const t = getToken();
  if (t) headers.authorization = `Bearer ${t}`;
  if (init.body !== undefined) headers["content-type"] = "application/json";
  const res = await fetch(path, { method: init.method ?? "GET", headers, body: init.body === undefined ? undefined : JSON.stringify(init.body) });
  if (res.status === 204) return undefined as T;
  const j = await res.json().catch(() => ({}));
  if (!res.ok) throw new ApiError(res.status, j?.error?.code ?? "HTTP", j?.error?.message ?? `HTTP ${res.status}`);
  return j as T;
}

export type JobState = "available" | "running" | "succeeded" | "dead" | "cancelled";
export type Job = {
  id: string;
  queue: string;
  kind: string;
  payload: unknown;
  priority: number;
  state: JobState;
  runAt: string;
  attempts: number;
  maxAttempts: number;
  leaseOwner: string | null;
  leaseExpiresAt: string | null;
  idempotencyKey: string | null;
  result: unknown;
  lastError: string | null;
  createdAt: string;
  finishedAt: string | null;
  backoff: { kind: string; baseMs: number; capMs: number; jitter: string };
};
export type Attempt = { attempt: number; worker: string; outcome: string; error: string | null; startedAt: string; finishedAt: string | null };
export type QueueStats = { queue: string; paused: boolean; counts: Record<JobState, number>; due: number; oldestDueMs: number; succeededLastMinute: number };
export type DeliveryState = "pending" | "delivering" | "retrying" | "delivered" | "dead" | "cancelled";
export type Delivery = {
  id: string;
  eventId: string;
  eventType: string;
  endpointId: string;
  endpointUrl: string;
  jobId: string;
  state: DeliveryState;
  attempts: number;
  maxAttempts: number;
  nextAttemptAt: string | null;
  lastError: string | null;
  replays: number;
  createdAt: string;
  attemptLog?: Array<{ jobAttempt: number; statusCode: number | null; durationMs: number; error: string | null; response: string | null; signatureTs: number; createdAt: string }>;
};
export type Endpoint = { id: string; url: string; eventTypes: string[]; enabled: boolean; maxAttempts: number; timeoutMs: number; createdAt: string };
export type RunState = "running" | "succeeded" | "failed" | "cancelled";
export type Run = { id: string; workflow: string; input: unknown; state: RunState; output: unknown; error: string | null; createdAt: string; finishedAt: string | null; progress?: { done: number; total: number } };
export type Step = { step: string; deps: string[]; state: string; jobId: string | null; attempts: number; executions: number; output: unknown; lastError: string | null; finishedAt: string | null };
export type Stats = {
  jobs: Record<JobState, number> & { succeededLastMinute: number };
  queues: QueueStats[];
  deliveries: Record<DeliveryState, number>;
  runs: Record<RunState, number>;
  serverTime: string;
};
