/**
 * Shared helpers for the failure drills. Every drill WIPES the database in DRILL_DATABASE_URL,
 * starts real API and worker processes, injects a failure, and checks the invariants afterwards.
 */
import { spawn, type ChildProcess } from "node:child_process";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";

const here = dirname(fileURLToPath(import.meta.url));
export const root = join(here, "../..");
export const url = process.env.DRILL_DATABASE_URL ?? "";
if (!url) {
  console.error("DRILL_DATABASE_URL is required (it is wiped). See README 'Failure drills'.");
  process.exit(2);
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export function pool(max = 5): pg.Pool {
  const p = new pg.Pool({ connectionString: url, max, application_name: "drill" });
  p.on("error", () => undefined);
  p.on("connect", (c) => c.on("error", () => undefined));
  return p;
}

export async function reset(): Promise<pg.Pool> {
  const p = pool();
  await p.query("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  const { migrate } = await import("../../apps/platform/src/db.js");
  const { createPool } = await import("@backbeat/core");
  const mp = createPool(url, 1);
  await migrate(mp);
  await mp.end();
  return p;
}

export type Proc = { p: ChildProcess; name: string; lines: string[]; exited: Promise<number | null> };

// Never leave a child behind, even when a drill throws.
const children: Proc[] = [];
process.on("exit", () => {
  for (const c of children) if (c.p.exitCode === null && !c.p.signalCode) c.p.kill("SIGKILL");
});

function launch(name: string, script: string, env: Record<string, string>): Proc {
  const p = spawn(process.execPath, ["--import", "tsx", join(root, script)], {
    cwd: root,
    env: { ...process.env, DATABASE_URL: url, LOG_LEVEL: "warn", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const lines: string[] = [];
  const onData = (d: Buffer) => {
    for (const l of d.toString().split("\n")) if (l.trim()) lines.push(l);
    if (lines.length > 5000) lines.splice(0, lines.length - 5000);
  };
  p.stdout!.on("data", onData);
  p.stderr!.on("data", onData);
  const exited = new Promise<number | null>((r) => p.once("exit", (c) => r(c)));
  const proc = { p, name, lines, exited };
  children.push(proc);
  return proc;
}

export async function startWorker(name: string, env: Record<string, string> = {}): Promise<Proc> {
  const w = launch(name, "apps/platform/src/worker.ts", { POLL_MS: "50", REAP_MS: "250", ...env });
  await waitForLine(w, '"ready"', 20_000);
  return w;
}

export async function startApi(port: number, env: Record<string, string> = {}): Promise<Proc> {
  const a = launch("api", "apps/platform/src/api.ts", { PORT: String(port), WEB_ROOT: "/nonexistent", BACKBEAT_TOKEN: TOKEN, ...env });
  await waitForLine(a, '"listening"', 20_000);
  return a;
}

export const TOKEN = "drill-token";
export const H = { "content-type": "application/json", authorization: `Bearer ${TOKEN}` };

async function waitForLine(proc: Proc, needle: string, timeoutMs: number): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (proc.lines.some((l) => l.includes(needle))) return;
    if (proc.p.exitCode !== null) throw new Error(`${proc.name} exited early:\n${proc.lines.slice(-20).join("\n")}`);
    await sleep(25);
  }
  throw new Error(`${proc.name} did not log ${needle} in time:\n${proc.lines.slice(-20).join("\n")}`);
}

export async function kill9(proc: Proc): Promise<void> {
  proc.p.kill("SIGKILL");
  await proc.exited;
}

export async function stop(proc: Proc): Promise<void> {
  if (proc.p.exitCode !== null || proc.p.signalCode) return;
  proc.p.kill("SIGTERM");
  await Promise.race([proc.exited, sleep(10_000).then(() => proc.p.kill("SIGKILL"))]);
}

export async function until(pred: () => Promise<boolean>, timeoutMs: number, label: string): Promise<number> {
  const t0 = Date.now();
  while (Date.now() - t0 < timeoutMs) {
    try {
      if (await pred()) return Date.now() - t0;
    } catch {
      /* database may be restarting */
    }
    await sleep(200);
  }
  throw new Error(`timed out waiting for: ${label}`);
}

export type Check = { name: string; ok: boolean; detail?: unknown };

/** Print the result, save it under bench/results/, and exit non-zero if any check failed. */
export function report(drill: string, setup: Record<string, unknown>, observed: Record<string, unknown>, checks: Check[]): never {
  const ok = checks.every((c) => c.ok);
  const out = { drill, at: new Date().toISOString(), ok, setup, observed, checks };
  mkdirSync(join(root, "bench/results"), { recursive: true });
  writeFileSync(join(root, `bench/results/drill-${drill}.json`), JSON.stringify(out, null, 2) + "\n");
  console.log(`\n== drill:${drill} ${ok ? "PASSED" : "FAILED"} ==`);
  console.log(JSON.stringify({ setup, observed }, null, 2));
  for (const c of checks) console.log(`${c.ok ? "  ok  " : "  FAIL"} ${c.name}${c.detail !== undefined ? `  (${JSON.stringify(c.detail)})` : ""}`);
  process.exit(ok ? 0 : 1);
}

/** Invariant checks on bb_jobs that every drill can run. */
export async function jobInvariants(db: pg.Pool, queue: string): Promise<Check[]> {
  const q = async (sql: string, args: unknown[] = [queue]) => (await db.query(sql, args)).rows;
  const multiSuccess = await q("SELECT a.job_id FROM bb_attempts a JOIN bb_jobs j ON j.id = a.job_id WHERE j.queue = $1 AND a.outcome = 'succeeded' GROUP BY a.job_id HAVING count(*) > 1");
  const overMax = await q("SELECT id FROM bb_jobs WHERE queue = $1 AND attempts > max_attempts");
  const leaseMismatch = await q("SELECT id FROM bb_jobs WHERE queue = $1 AND ((state = 'running') <> (lease_token IS NOT NULL))");
  // INV-1/INV-2 evidence: attempts of one job never overlap in time unless the earlier lease expired.
  const overlaps = await q(
    `SELECT a.job_id FROM bb_attempts a JOIN bb_attempts b ON a.job_id = b.job_id AND b.attempt = a.attempt + 1
       JOIN bb_jobs j ON j.id = a.job_id
      WHERE j.queue = $1 AND a.outcome <> 'lease_expired' AND a.finished_at > b.started_at`,
  );
  return [
    { name: "every job completed at most once (one succeeded attempt)", ok: multiSuccess.length === 0, detail: multiSuccess.length },
    { name: "no job exceeded max_attempts", ok: overMax.length === 0, detail: overMax.length },
    { name: "lease held iff running", ok: leaseMismatch.length === 0, detail: leaseMismatch.length },
    { name: "a job's attempts never overlapped, except after a lease expiry", ok: overlaps.length === 0, detail: overlaps.length },
  ];
}
