import { StrictMode, useCallback, useEffect, useState, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { api, ApiError, getToken, setToken, type Attempt, type Delivery, type Endpoint, type Job, type QueueStats, type Run, type Stats, type Step } from "./api";
import "./app.css";

// ------------------------------------------------------------------ routing (hash based)
function useRoute(): string[] {
  const [hash, setHash] = useState(location.hash);
  useEffect(() => {
    const on = () => setHash(location.hash);
    addEventListener("hashchange", on);
    return () => removeEventListener("hashchange", on);
  }, []);
  return (hash.replace(/^#\/?/, "") || "overview").split("/");
}
const go = (path: string) => (location.hash = `#/${path}`);

// ------------------------------------------------------------------ data hook with polling
function usePoll<T>(path: string | null, everyMs = 2000): { data: T | null; error: ApiError | Error | null; reload: () => void } {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<ApiError | Error | null>(null);
  const [tick, setTick] = useState(0);
  const reload = useCallback(() => setTick((t) => t + 1), []);
  useEffect(() => {
    if (!path) return;
    let live = true;
    const load = () =>
      api<T>(path).then(
        (d) => live && (setData(d), setError(null)),
        (e) => live && setError(e),
      );
    void load();
    const t = setInterval(load, everyMs);
    return () => {
      live = false;
      clearInterval(t);
    };
  }, [path, everyMs, tick]);
  return { data, error, reload };
}

// ------------------------------------------------------------------ formatting
const ago = (iso: string | null) => {
  if (!iso) return "—";
  const s = Math.round((Date.now() - new Date(iso).getTime()) / 1000);
  if (s < -1) return `in ${fmtDur(-s * 1000)}`;
  if (s < 60) return `${Math.max(s, 0)}s ago`;
  if (s < 3600) return `${Math.floor(s / 60)}m ago`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ago`;
  return new Date(iso).toLocaleDateString();
};
const fmtDur = (ms: number) => (ms < 1000 ? `${Math.round(ms)} ms` : ms < 60_000 ? `${(ms / 1000).toFixed(1)} s` : ms < 3_600_000 ? `${Math.round(ms / 60_000)} min` : `${(ms / 3_600_000).toFixed(1)} h`);
const n = (x: number) => x.toLocaleString("en-GB");
const short = (v: unknown, max = 80) => {
  const s = typeof v === "string" ? v : JSON.stringify(v);
  return s && s.length > max ? s.slice(0, max - 1) + "…" : (s ?? "");
};

function Badge({ state }: { state: string }) {
  return <span className={`badge b-${state}`}>{state}</span>;
}

function Empty({ children }: { children: ReactNode }) {
  return <div className="empty">{children}</div>;
}

function Problem({ error }: { error: Error | null }) {
  if (!error) return null;
  if (error instanceof ApiError && error.status === 401) return <div className="problem">The token was refused. Enter the operator token in the top bar.</div>;
  return <div className="problem">Could not load: {error.message}. Retrying every 2 seconds.</div>;
}

function Loading() {
  return <div className="loading" aria-live="polite">Loading…</div>;
}

function Action({ label, onRun, tone = "plain", disabled }: { label: string; onRun: () => Promise<unknown>; tone?: "plain" | "primary" | "danger"; disabled?: boolean }) {
  const [busy, setBusy] = useState(false);
  const [msg, setMsg] = useState<string | null>(null);
  return (
    <span className="action">
      <button
        className={`btn btn-${tone}`}
        disabled={busy || disabled}
        onClick={async () => {
          setBusy(true);
          setMsg(null);
          try {
            await onRun();
          } catch (e) {
            setMsg((e as Error).message);
          } finally {
            setBusy(false);
          }
        }}
      >
        {busy ? "Working…" : label}
      </button>
      {msg && <span className="action-err" role="alert">{msg}</span>}
    </span>
  );
}

// ------------------------------------------------------------------ overview
function Overview() {
  const { data, error } = usePoll<Stats>("/v1/stats");
  if (!data) return error ? <Problem error={error} /> : <Loading />;
  const s = data;
  const tiles: Array<[string, number, string, string]> = [
    ["Waiting", s.jobs.available, "available", "jobs?state=available"],
    ["Running", s.jobs.running, "running", "jobs?state=running"],
    ["Done in the last minute", s.jobs.succeededLastMinute, "succeeded", "jobs?state=succeeded"],
    ["Dead letters", s.jobs.dead, "dead", "dead-letters"],
    ["Webhooks retrying", s.deliveries.retrying + s.deliveries.pending, "retrying", "webhooks?state=retrying"],
    ["Webhooks dead", s.deliveries.dead, "dead", "webhooks?state=dead"],
    ["Workflows running", s.runs.running, "running", "workflows?state=running"],
    ["Workflows failed", s.runs.failed, "failed", "workflows?state=failed"],
  ];
  const lagging = [...s.queues].sort((a, b) => b.oldestDueMs - a.oldestDueMs)[0];
  return (
    <>
      <Problem error={error} />
      <div className="tiles">
        {tiles.map(([label, value, tone, href]) => (
          <a key={label} className={`tile t-${tone}`} href={`#/${href}`}>
            <span className="tile-v">{n(value)}</span>
            <span className="tile-l">{label}</span>
          </a>
        ))}
      </div>
      <h2>Queues</h2>
      <QueueTable queues={s.queues} />
      <p className="note">
        {s.jobs.dead > 0 ? (
          <>
            <strong>{n(s.jobs.dead)} dead letters</strong> need a decision: open <a href="#/dead-letters">Dead letters</a> to requeue or cancel them.{" "}
          </>
        ) : (
          "No dead letters. "
        )}
        {lagging && lagging.oldestDueMs > 5000 ? `Queue ${lagging.queue} has work waiting ${fmtDur(lagging.oldestDueMs)}.` : "No queue is lagging."}
      </p>
    </>
  );
}

function QueueTable({ queues, onChange }: { queues: QueueStats[]; onChange?: () => void }) {
  if (queues.length === 0) return <Empty>No queues yet. Enqueue a job with POST /v1/jobs, or run npm run demo.</Empty>;
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Queue</th>
            <th className="r">Waiting</th>
            <th className="r">Running</th>
            <th className="r">Succeeded</th>
            <th className="r">Dead</th>
            <th className="r">Oldest waiting</th>
            <th className="r">Done / min</th>
            {onChange && <th>Control</th>}
          </tr>
        </thead>
        <tbody>
          {queues.map((q) => (
            <tr key={q.queue}>
              <td>
                <a href={`#/jobs?queue=${encodeURIComponent(q.queue)}`} className="mono">
                  {q.queue}
                </a>{" "}
                {q.paused && <Badge state="paused" />}
              </td>
              <td className="r num">{n(q.counts.available)}</td>
              <td className="r num">{n(q.counts.running)}</td>
              <td className="r num">{n(q.counts.succeeded)}</td>
              <td className="r num">{q.counts.dead ? <a href={`#/dead-letters?queue=${encodeURIComponent(q.queue)}`}>{n(q.counts.dead)}</a> : 0}</td>
              <td className="r num">{q.oldestDueMs ? fmtDur(q.oldestDueMs) : "—"}</td>
              <td className="r num">{n(q.succeededLastMinute)}</td>
              {onChange && (
                <td>
                  <Action label={q.paused ? "Resume" : "Pause"} onRun={async () => (await api(`/v1/queues/${encodeURIComponent(q.queue)}/${q.paused ? "resume" : "pause"}`, { method: "POST" }), onChange())} />
                </td>
              )}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Queues() {
  const { data, error, reload } = usePoll<{ queues: QueueStats[] }>("/v1/queues");
  if (!data) return error ? <Problem error={error} /> : <Loading />;
  return (
    <>
      <Problem error={error} />
      <QueueTable queues={data.queues} onChange={reload} />
      <p className="note">Pausing a queue stops new claims. Jobs already running finish under their lease.</p>
    </>
  );
}

// ------------------------------------------------------------------ jobs
function query(): URLSearchParams {
  const q = location.hash.split("?")[1] ?? "";
  return new URLSearchParams(q);
}

function JobList({ dead = false }: { dead?: boolean }) {
  const q = query();
  const queue = q.get("queue") ?? "";
  const state = dead ? "dead" : (q.get("state") ?? "");
  const params = new URLSearchParams();
  if (queue) params.set("queue", queue);
  if (state && !dead) params.set("state", state);
  params.set("limit", "100");
  const { data, error, reload } = usePoll<{ jobs: Job[] }>(dead ? `/v1/dead-letters?${params}` : `/v1/jobs?${params}`);
  const setFilter = (k: string, v: string) => {
    const p = query();
    if (v) p.set(k, v);
    else p.delete(k);
    go(`${dead ? "dead-letters" : "jobs"}?${p}`);
  };
  return (
    <>
      <div className="filters">
        <label>
          Queue
          <input defaultValue={queue} placeholder="all queues" onKeyDown={(e) => e.key === "Enter" && setFilter("queue", (e.target as HTMLInputElement).value.trim())} onBlur={(e) => e.target.value.trim() !== queue && setFilter("queue", e.target.value.trim())} />
        </label>
        {!dead && (
          <label>
            State
            <select value={state} onChange={(e) => setFilter("state", e.target.value)}>
              <option value="">all states</option>
              {["available", "running", "succeeded", "dead", "cancelled"].map((s) => (
                <option key={s}>{s}</option>
              ))}
            </select>
          </label>
        )}
        {dead && queue && <Action tone="primary" label={`Requeue every dead job in ${queue}`} onRun={async () => (await api("/v1/dead-letters/requeue", { method: "POST", body: { queue } }), reload())} />}
      </div>
      <Problem error={error} />
      {!data ? (
        !error && <Loading />
      ) : data.jobs.length === 0 ? (
        <Empty>{dead ? "No dead letters. Every job either succeeded or is still being retried." : "No jobs match these filters."}</Empty>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Job</th>
                <th>Queue · kind</th>
                <th>State</th>
                <th className="r">Attempts</th>
                <th>{dead ? "Last error" : "Payload"}</th>
                <th>{dead ? "Died" : "Created"}</th>
                {dead && <th>Control</th>}
              </tr>
            </thead>
            <tbody>
              {data.jobs.map((j) => (
                <tr key={j.id}>
                  <td>
                    <a className="mono" href={`#/job/${j.id}`}>
                      #{j.id}
                    </a>
                  </td>
                  <td>
                    <span className="mono">{j.queue}</span> <span className="muted">· {j.kind}</span>
                  </td>
                  <td>
                    <Badge state={j.state} />
                  </td>
                  <td className="r num">
                    {j.attempts}/{j.maxAttempts}
                  </td>
                  <td className="mono small clip">{dead ? short(j.lastError, 70) : short(j.payload, 60)}</td>
                  <td className="muted">{ago(dead ? j.finishedAt : j.createdAt)}</td>
                  {dead && (
                    <td className="nowrap">
                      <Action tone="primary" label="Requeue" onRun={async () => (await api(`/v1/jobs/${j.id}/requeue`, { method: "POST" }), reload())} />{" "}
                      <Action label="Cancel" onRun={async () => (await api(`/v1/jobs/${j.id}/cancel`, { method: "POST" }), reload())} />
                    </td>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

function JobDetail({ id }: { id: string }) {
  const { data, error, reload } = usePoll<{ job: Job; attempts: Attempt[] }>(`/v1/jobs/${id}`);
  if (!data) return error ? <Problem error={error} /> : <Loading />;
  const { job, attempts } = data;
  return (
    <>
      <div className="head-row">
        <h2>
          Job <span className="mono">#{job.id}</span> <Badge state={job.state} />
        </h2>
        <div className="row-actions">
          {job.state === "dead" && <Action tone="primary" label="Requeue" onRun={async () => (await api(`/v1/jobs/${job.id}/requeue`, { method: "POST" }), reload())} />}
          {(job.state === "available" || job.state === "dead") && <Action tone="danger" label="Cancel" onRun={async () => (await api(`/v1/jobs/${job.id}/cancel`, { method: "POST" }), reload())} />}
        </div>
      </div>
      <dl className="facts">
        <dt>Queue</dt>
        <dd className="mono">{job.queue}</dd>
        <dt>Kind</dt>
        <dd className="mono">{job.kind}</dd>
        <dt>Attempts</dt>
        <dd>
          {job.attempts} of {job.maxAttempts}
        </dd>
        <dt>Backoff</dt>
        <dd>
          {job.backoff.kind}, base {fmtDur(job.backoff.baseMs)}, cap {fmtDur(job.backoff.capMs)}, {job.backoff.jitter} jitter
        </dd>
        <dt>{job.state === "available" ? "Runs" : "Run at"}</dt>
        <dd>{ago(job.runAt)}</dd>
        <dt>Lease</dt>
        <dd className="mono small">{job.leaseOwner ? `${job.leaseOwner}, expires ${ago(job.leaseExpiresAt)}` : "none"}</dd>
        <dt>Idempotency key</dt>
        <dd className="mono small">{job.idempotencyKey ?? "—"}</dd>
        {job.lastError && (
          <>
            <dt>Last error</dt>
            <dd className="mono small err">{job.lastError}</dd>
          </>
        )}
      </dl>
      <div className="two">
        <div>
          <h3>Payload</h3>
          <pre>{JSON.stringify(job.payload, null, 2)}</pre>
        </div>
        <div>
          <h3>Result</h3>
          <pre>{job.result === null ? "—" : JSON.stringify(job.result, null, 2)}</pre>
        </div>
      </div>
      <h3>Attempts</h3>
      {attempts.length === 0 ? (
        <Empty>Not claimed yet.</Empty>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th className="r">#</th>
                <th>Worker</th>
                <th>Outcome</th>
                <th>Started</th>
                <th className="r">Took</th>
                <th>Error</th>
              </tr>
            </thead>
            <tbody>
              {attempts.map((a) => (
                <tr key={a.attempt}>
                  <td className="r num">{a.attempt}</td>
                  <td className="mono small">{a.worker}</td>
                  <td>
                    <Badge state={a.outcome} />
                  </td>
                  <td className="muted">{ago(a.startedAt)}</td>
                  <td className="r num">{a.finishedAt ? fmtDur(new Date(a.finishedAt).getTime() - new Date(a.startedAt).getTime()) : "—"}</td>
                  <td className="mono small clip">{a.error ?? ""}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

// ------------------------------------------------------------------ webhooks
function Webhooks() {
  const q = query();
  const state = q.get("state") ?? "";
  const endpoint = q.get("endpoint") ?? "";
  const p = new URLSearchParams({ limit: "100" });
  if (state) p.set("state", state);
  if (endpoint) p.set("endpoint", endpoint);
  const eps = usePoll<{ endpoints: Endpoint[] }>("/v1/endpoints", 5000);
  const { data, error, reload } = usePoll<{ deliveries: Delivery[] }>(`/v1/deliveries?${p}`);
  const setFilter = (k: string, v: string) => {
    const x = query();
    if (v) x.set(k, v);
    else x.delete(k);
    go(`webhooks?${x}`);
  };
  return (
    <>
      <h2>Endpoints</h2>
      {!eps.data ? (
        <Loading />
      ) : eps.data.endpoints.length === 0 ? (
        <Empty>No endpoints. Register one with POST /v1/endpoints.</Empty>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Endpoint</th>
                <th>URL</th>
                <th>Events</th>
                <th className="r">Attempts</th>
                <th className="r">Timeout</th>
                <th>Status</th>
              </tr>
            </thead>
            <tbody>
              {eps.data.endpoints.map((e) => (
                <tr key={e.id}>
                  <td>
                    <a className="mono" href={`#/webhooks?endpoint=${e.id}`}>
                      {e.id}
                    </a>
                  </td>
                  <td className="mono small clip">{e.url}</td>
                  <td className="mono small">{e.eventTypes.join(", ")}</td>
                  <td className="r num">{e.maxAttempts}</td>
                  <td className="r num">{fmtDur(e.timeoutMs)}</td>
                  <td>{e.enabled ? <Badge state="enabled" /> : <Badge state="disabled" />}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <h2>Deliveries</h2>
      <div className="filters">
        <label>
          State
          <select value={state} onChange={(e) => setFilter("state", e.target.value)}>
            <option value="">all states</option>
            {["pending", "delivering", "retrying", "delivered", "dead"].map((s) => (
              <option key={s}>{s}</option>
            ))}
          </select>
        </label>
        {endpoint && (
          <button className="btn btn-plain" onClick={() => setFilter("endpoint", "")}>
            Show every endpoint
          </button>
        )}
      </div>
      <Problem error={error} />
      {!data ? (
        !error && <Loading />
      ) : data.deliveries.length === 0 ? (
        <Empty>No deliveries match. Emit an event with POST /v1/events.</Empty>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Delivery</th>
                <th>Event</th>
                <th>Endpoint</th>
                <th>State</th>
                <th className="r">Attempts</th>
                <th>Next or last</th>
                <th>Control</th>
              </tr>
            </thead>
            <tbody>
              {data.deliveries.map((d) => (
                <tr key={d.id}>
                  <td>
                    <a className="mono" href={`#/delivery/${d.id}`}>
                      {d.id}
                    </a>
                  </td>
                  <td>
                    <span className="mono small">{d.eventType}</span>
                  </td>
                  <td className="mono small clip narrow" title={d.endpointUrl}>{(() => { try { const u = new URL(d.endpointUrl); return `${u.host.split(".")[0]}…${u.pathname}`; } catch { return d.endpointUrl; } })()}</td>
                  <td>
                    <Badge state={d.state} />
                    {d.replays > 0 && <span className="muted small"> · replayed {d.replays}×</span>}
                  </td>
                  <td className="r num">
                    {d.attempts}/{d.maxAttempts}
                  </td>
                  <td className="small clip">{d.state === "retrying" ? `retry ${ago(d.nextAttemptAt)}` : d.lastError && d.state === "dead" ? <span className="err mono">{short(d.lastError, 50)}</span> : <span className="muted">{ago(d.createdAt)}</span>}</td>
                  <td>{(d.state === "delivered" || d.state === "dead") && <Action tone={d.state === "dead" ? "primary" : "plain"} label="Replay" onRun={async () => (await api(`/v1/deliveries/${d.id}/replay`, { method: "POST" }), reload())} />}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

function DeliveryDetail({ id }: { id: string }) {
  const { data, error, reload } = usePoll<{ delivery: Delivery }>(`/v1/deliveries/${id}`);
  if (!data) return error ? <Problem error={error} /> : <Loading />;
  const d = data.delivery;
  return (
    <>
      <div className="head-row">
        <h2>
          Delivery <span className="mono">{d.id}</span> <Badge state={d.state} />
        </h2>
        <div className="row-actions">{(d.state === "delivered" || d.state === "dead") && <Action tone="primary" label="Replay delivery" onRun={async () => (await api(`/v1/deliveries/${d.id}/replay`, { method: "POST" }), reload())} />}</div>
      </div>
      <dl className="facts">
        <dt>Event</dt>
        <dd className="mono">
          {d.eventId} <span className="muted">({d.eventType})</span>
        </dd>
        <dt>Endpoint</dt>
        <dd className="mono small">{d.endpointUrl}</dd>
        <dt>Attempts</dt>
        <dd>
          {d.attempts} of {d.maxAttempts} on the current job · replayed {d.replays}×
        </dd>
        <dt>Job</dt>
        <dd>
          <a className="mono" href={`#/job/${d.jobId}`}>
            #{d.jobId}
          </a>
        </dd>
      </dl>
      <h3>Attempt log</h3>
      <p className="note">Every attempt sends the same event id and body. Only the timestamp and the HMAC-SHA256 signature change.</p>
      {(d.attemptLog ?? []).length === 0 ? (
        <Empty>No HTTP attempt yet.</Empty>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>When</th>
                <th className="r">Job · try</th>
                <th className="r">Status</th>
                <th className="r">Took</th>
                <th>Signed at (t=)</th>
                <th>Error or response</th>
              </tr>
            </thead>
            <tbody>
              {(d.attemptLog ?? []).map((a, i) => (
                <tr key={i}>
                  <td className="muted">{ago(a.createdAt)}</td>
                  <td className="r num">{a.jobAttempt}</td>
                  <td className="r">{a.statusCode === null ? <Badge state="failed" /> : <span className={`num ${a.statusCode < 300 ? "ok" : "err"}`}>{a.statusCode}</span>}</td>
                  <td className="r num">{fmtDur(a.durationMs)}</td>
                  <td className="mono small">{a.signatureTs}</td>
                  <td className="mono small clip">{a.error ?? short(a.response, 70)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

// ------------------------------------------------------------------ workflows
function Workflows() {
  const q = query();
  const state = q.get("state") ?? "";
  const p = new URLSearchParams({ limit: "100" });
  if (state) p.set("state", state);
  const defs = usePoll<{ workflows: Array<{ name: string; description: string | null; steps: Array<{ step: string; deps: string[] }> }> }>("/v1/workflows", 30_000);
  const { data, error } = usePoll<{ runs: Run[] }>(`/v1/runs?${p}`);
  return (
    <>
      <h2>Definitions</h2>
      <div className="defs">
        {(defs.data?.workflows ?? []).map((w) => (
          <div className="def" key={w.name}>
            <div className="def-head">
              <span className="mono">{w.name}</span>
              <Action
                label="Start a run"
                onRun={async () => {
                  const input = w.name === "order-fulfilment" ? { order: `ord_${Math.random().toString(36).slice(2, 8)}`, amount: 4200 } : w.name === "nightly-report" ? { day: new Date().toISOString().slice(0, 10) } : { ms: 200 };
                  const r = await api<{ run: Run }>(`/v1/workflows/${w.name}/runs`, { method: "POST", body: { input } });
                  go(`run/${r.run.id}`);
                }}
              />
            </div>
            {w.description && <p className="muted small">{w.description}</p>}
          </div>
        ))}
      </div>
      <h2>Runs</h2>
      <div className="filters">
        <label>
          State
          <select value={state} onChange={(e) => go(e.target.value ? `workflows?state=${e.target.value}` : "workflows")}>
            <option value="">all states</option>
            {["running", "succeeded", "failed", "cancelled"].map((s) => (
              <option key={s}>{s}</option>
            ))}
          </select>
        </label>
      </div>
      <Problem error={error} />
      {!data ? (
        !error && <Loading />
      ) : data.runs.length === 0 ? (
        <Empty>No runs. Start one above or with POST /v1/workflows/:name/runs.</Empty>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Run</th>
                <th>Workflow</th>
                <th>State</th>
                <th>Progress</th>
                <th>Started</th>
                <th>Error</th>
              </tr>
            </thead>
            <tbody>
              {data.runs.map((r) => (
                <tr key={r.id}>
                  <td>
                    <a className="mono" href={`#/run/${r.id}`}>
                      {r.id}
                    </a>
                  </td>
                  <td className="mono small">{r.workflow}</td>
                  <td>
                    <Badge state={r.state} />
                  </td>
                  <td>
                    <span className="bar" aria-label={`${r.progress?.done} of ${r.progress?.total} steps`}>
                      <i style={{ width: `${((r.progress?.done ?? 0) / Math.max(1, r.progress?.total ?? 1)) * 100}%` }} />
                    </span>{" "}
                    <span className="num small">
                      {r.progress?.done}/{r.progress?.total}
                    </span>
                  </td>
                  <td className="muted">{ago(r.createdAt)}</td>
                  <td className="mono small clip err">{short(r.error ?? "", 60)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

/** Lay the steps out in columns by depth (longest path from a root). */
function levels(steps: Step[]): Step[][] {
  const depth = new Map<string, number>();
  const by = new Map(steps.map((s) => [s.step, s]));
  const d = (name: string): number => {
    if (depth.has(name)) return depth.get(name)!;
    const s = by.get(name)!;
    const v = s.deps.length ? 1 + Math.max(...s.deps.map(d)) : 0;
    depth.set(name, v);
    return v;
  };
  const cols: Step[][] = [];
  for (const s of steps) (cols[d(s.step)] ??= []).push(s);
  return cols;
}

function RunDetail({ id }: { id: string }) {
  const { data, error, reload } = usePoll<{ run: Run & { steps: Step[] } }>(`/v1/runs/${id}`, 1000);
  if (!data) return error ? <Problem error={error} /> : <Loading />;
  const r = data.run;
  return (
    <>
      <div className="head-row">
        <h2>
          Run <span className="mono">{r.id}</span> <Badge state={r.state} />
        </h2>
        <div className="row-actions">
          {r.state === "failed" && <Action tone="primary" label="Retry failed steps" onRun={async () => (await api(`/v1/runs/${r.id}/retry`, { method: "POST" }), reload())} />}
          {(r.state === "running" || r.state === "failed") && <Action tone="danger" label="Cancel run" onRun={async () => (await api(`/v1/runs/${r.id}/cancel`, { method: "POST" }), reload())} />}
        </div>
      </div>
      <p className="muted">
        <span className="mono">{r.workflow}</span> · started {ago(r.createdAt)}
        {r.finishedAt && ` · finished ${ago(r.finishedAt)}`}
      </p>
      {r.error && <div className="problem">{r.error}</div>}
      <div className="graph" role="list" aria-label="Workflow steps by dependency level">
        {levels(r.steps).map((col, i) => (
          <div className="col" key={i}>
            {col.map((s) => (
              <div className={`node n-${s.state}`} key={s.step} role="listitem">
                <div className="node-top">
                  <span className="mono">{s.step}</span>
                  <Badge state={s.state} />
                </div>
                <div className="node-meta small">
                  {s.deps.length ? <span className="muted">after {s.deps.join(", ")}</span> : <span className="muted">root</span>}
                </div>
                <div className="node-meta small">
                  runs {s.executions} · attempts {s.attempts}
                  {s.jobId && (
                    <>
                      {" · "}
                      <a className="mono" href={`#/job/${s.jobId}`}>
                        job #{s.jobId}
                      </a>
                    </>
                  )}
                </div>
                {s.output !== null && s.output !== undefined && <div className="mono small clip out">{short(s.output, 48)}</div>}
                {s.lastError && s.state !== "succeeded" && <div className="mono small clip err">{short(s.lastError, 48)}</div>}
              </div>
            ))}
          </div>
        ))}
      </div>
      <div className="two">
        <div>
          <h3>Input</h3>
          <pre>{JSON.stringify(r.input, null, 2)}</pre>
        </div>
        <div>
          <h3>Output</h3>
          <pre>{r.output === null ? "—" : JSON.stringify(r.output, null, 2)}</pre>
        </div>
      </div>
    </>
  );
}

// ------------------------------------------------------------------ shell
const NAV: Array<[string, string]> = [
  ["overview", "Overview"],
  ["queues", "Queues"],
  ["jobs", "Jobs"],
  ["dead-letters", "Dead letters"],
  ["webhooks", "Webhooks"],
  ["workflows", "Workflows"],
];
const TITLE: Record<string, string> = { overview: "Overview", queues: "Queues", jobs: "Jobs", job: "Job", "dead-letters": "Dead letters", webhooks: "Webhook deliveries", delivery: "Delivery", workflows: "Workflow runs", run: "Run" };
const SECTION_OF: Record<string, string> = { job: "jobs", delivery: "webhooks", run: "workflows" };

function TokenBox() {
  const [t, setT] = useState(getToken());
  const [saved, setSaved] = useState(!!getToken());
  return (
    <form
      className="token"
      onSubmit={(e) => {
        e.preventDefault();
        setToken(t.trim());
        setSaved(!!t.trim());
        location.reload();
      }}
    >
      <label htmlFor="tok" className="sr">
        Operator token
      </label>
      <input id="tok" type="password" autoComplete="off" placeholder="operator token" value={t} onChange={(e) => setT(e.target.value)} />
      <button className="btn btn-plain">{saved ? "Update" : "Use token"}</button>
      {saved && (
        <button
          type="button"
          className="btn btn-plain"
          onClick={() => {
            setToken("");
            location.reload();
          }}
        >
          Forget
        </button>
      )}
    </form>
  );
}

function App() {
  const [page, arg] = useRoute();
  const base = (page ?? "overview").split("?")[0]!;
  const active = SECTION_OF[base] ?? base;
  useEffect(() => {
    document.title = `${TITLE[base] ?? "Console"} · Backbeat`;
  }, [base]);
  let body: ReactNode;
  switch (base) {
    case "queues":
      body = <Queues />;
      break;
    case "jobs":
      body = <JobList key={location.hash} />;
      break;
    case "job":
      body = <JobDetail id={arg!} />;
      break;
    case "dead-letters":
      body = <JobList dead key={location.hash} />;
      break;
    case "webhooks":
      body = <Webhooks key={location.hash} />;
      break;
    case "delivery":
      body = <DeliveryDetail id={arg!} />;
      break;
    case "workflows":
      body = <Workflows key={location.hash} />;
      break;
    case "run":
      body = <RunDetail id={arg!} />;
      break;
    default:
      body = <Overview />;
  }
  return (
    <div className="shell">
      <a className="skip" href="#main">
        Skip to content
      </a>
      <aside className="side">
        <a className="brand" href="/">
          <svg viewBox="0 0 32 32" aria-hidden="true">
            <g fill="currentColor">
              <rect x="6" y="15" width="3" height="10" rx="1" />
              <rect x="11" y="9" width="3" height="16" rx="1" />
              <rect x="16" y="12" width="3" height="13" rx="1" />
              <rect x="21" y="6" width="3" height="19" rx="1" />
            </g>
          </svg>
          Backbeat
        </a>
        <nav aria-label="Console">
          {NAV.map(([k, label]) => (
            <a key={k} href={`#/${k}`} aria-current={active === k ? "page" : undefined}>
              {label}
            </a>
          ))}
        </nav>
        <p className="side-foot small">Jobs · Knock webhooks · Cadence workflows. A portfolio project on Postgres.</p>
      </aside>
      <div className="main-col">
        <header className="top">
          <h1>{TITLE[base] ?? "Overview"}</h1>
          <TokenBox />
        </header>
        <main id="main" tabIndex={-1}>
          {body}
        </main>
      </div>
    </div>
  );
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
