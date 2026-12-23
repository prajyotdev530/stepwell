import { useEffect } from "react";
import { getHistory, getRun, usePolled, type HistoryEvent, type PendingStep } from "./api";

type Row = {
  key: string; name: string; from: number; to?: number; claimed?: number;
  state: "done" | "failed" | "waiting" | "running"; note: string; takeover?: string;
};

const seconds = (ms: number) => `${(ms / 1000).toFixed(1)} s`;

// toRows turns history into one bar per step, wait, signal or cancel request.
function toRows(events: HistoryEvent[], pending: PendingStep[]): Row[] {
  const rows: Row[] = [];
  const byCommand = new Map<string, Row>();
  for (const e of events) {
    const at = Date.parse(e.createdAt);
    const p = JSON.parse(e.payload);
    const row = byCommand.get(e.commandId ?? "");
    const open = (name: string, note: string) => {
      const r: Row = { key: e.seq, name, from: at, state: "waiting", note };
      rows.push(r);
      byCommand.set(e.commandId ?? "", r);
    };
    switch (e.type) {
      case "StepScheduled": open(p.name, "waiting for a worker"); break;
      case "TimerStarted": open("sleep", seconds(p.millis)); break;
      case "SignalWaitStarted": open(`wait for ${p.name}`, "no signal yet"); break;
      case "StepCompleted":
      case "StepFailed":
        if (!row) break;
        row.to = at;
        row.claimed = Date.parse(p.claimed_at);
        row.state = e.type === "StepCompleted" ? "done" : "failed";
        row.note = `attempt ${p.attempt} on ${p.worker_id}` + (p.error ? `: ${p.error.message}` : "");
        row.takeover = p.last_error?.message;
        break;
      case "TimerFired": if (row && !row.to) { row.to = at; row.state = "done"; row.note = "time ran out"; } break;
      case "SignalReceived": {
        rows.push({ key: e.seq, name: `signal: ${p.name}`, from: at, to: at, state: "done", note: JSON.stringify(p.payload) });
        break;
      }
      case "CancelRequested": rows.push({ key: e.seq, name: "cancel requested", from: at, to: at, state: "failed", note: "" }); break;
    }
  }
  for (const s of pending) {
    const row = byCommand.get(s.commandId);
    if (!row) continue;
    row.takeover = s.lastError || undefined;
    if (s.workerId) { row.state = "running"; row.note = `attempt ${s.attempt} on ${s.workerId}`; }
    else if (s.attempt) row.note = `attempt ${s.attempt} failed, waiting to retry`;
  }
  // A signal ends the oldest wait with its name; history records only the signal itself.
  for (const s of rows.filter((r) => r.name.startsWith("signal: "))) {
    const wait = rows.find((r) => r.name === `wait for ${s.name.slice(8)}` && !r.to);
    if (wait) { wait.to = Math.max(wait.from, s.from); wait.state = "done"; wait.note = "signal received"; }
  }
  return rows;
}

export function Timeline({ id, onUnauthorized }: { id: string; onUnauthorized: () => void }) {
  const { data, error } = usePolled(async () => {
    const [run, history] = await Promise.all([getRun(id), getHistory(id)]);
    return { ...run, events: history.events ?? [] };
  }, id);
  useEffect(() => { if (error === "unauthorized") onUnauthorized(); }, [error]);
  const run = data?.run;
  const rows = data ? toRows(data.events, data.pendingSteps ?? []) : [];
  const start = run ? Date.parse(run.createdAt) : 0;
  const end = Math.max(run?.closedAt ? Date.parse(run.closedAt) : Date.now(), start + 1000);
  const left = (t: number) => `${Math.min(100, Math.max(0, (100 * (t - start)) / (end - start)))}%`;
  const width = (a: number, b: number) => `${Math.max(0, (100 * (b - a)) / (end - start))}%`;
  return (
    <main>
      <header>
        <h1><a href="#/">Runs</a> / {id}</h1>
        {run && <span className={`status ${run.status}`}>{run.status}</span>}
      </header>
      {error && <p className="warning">Can't reach the server: {error}. Retrying.</p>}
      {run?.error && <p className="warning">{run.error}</p>}
      {run && <p>{run.type}, {run.closedAt ? "took" : "running for"} {seconds(end - start)}</p>}
      <ol className="timeline">
        {rows.map((r) => (
          <li key={r.key}>
            <div className="what"><b>{r.name}</b><small>{r.note}</small></div>
            <div className="track">
              <i className={`bar ${r.state}`} style={{ left: left(r.from), width: width(r.from, r.to ?? end) }} />
              {r.takeover && <span className="takeover" style={{ left: left(r.claimed ?? r.from) }}>{r.takeover}</span>}
            </div>
            <div className="time">{seconds(r.from - start)}{r.to && r.to > r.from ? ` + ${seconds(r.to - r.from)}` : ""}</div>
          </li>
        ))}
      </ol>
      {run?.result && <><h2>Result</h2><pre>{JSON.stringify(JSON.parse(run.result), null, 2)}</pre></>}
      {data && <details><summary>All {data.events.length} events</summary>
        <table><tbody>{data.events.map((e) => (
          <tr key={e.seq}><td>{e.seq}</td><td>{e.type}</td><td><code>{e.payload}</code></td></tr>
        ))}</tbody></table>
      </details>}
    </main>
  );
}
