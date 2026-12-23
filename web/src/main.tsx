import { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import { listRuns, readToken, usePolled } from "./api";
import { Timeline } from "./Timeline";
import "./style.css";

function App() {
  const [token, setToken] = useState(readToken);
  const [hash, setHash] = useState(location.hash);
  useEffect(() => {
    const update = () => { setToken(readToken()); setHash(location.hash); };
    addEventListener("hashchange", update);
    return () => removeEventListener("hashchange", update);
  }, []);
  if (!token) return <SignIn onToken={setToken} />;
  const id = hash.startsWith("#/runs/") ? decodeURIComponent(hash.slice(7)) : "";
  const signOut = () => { sessionStorage.removeItem("token"); setToken(""); };
  return id ? <Timeline id={id} onUnauthorized={signOut} /> : <Runs onUnauthorized={signOut} />;
}

function SignIn({ onToken }: { onToken: (t: string) => void }) {
  return (
    <form className="signin" onSubmit={(e) => {
      e.preventDefault();
      const value = String(new FormData(e.currentTarget).get("token"));
      sessionStorage.setItem("token", value);
      onToken(value);
    }}>
      <h1>Stepwell</h1>
      <label>Server token <input name="token" type="password" autoFocus required /></label>
      <button>Open</button>
    </form>
  );
}

const statuses = ["", "running", "blocked", "completed", "failed", "cancelled"];

function Runs({ onUnauthorized }: { onUnauthorized: () => void }) {
  const [status, setStatus] = useState("");
  const { data, error } = usePolled(() => listRuns(status), status);
  useEffect(() => { if (error === "unauthorized") onUnauthorized(); }, [error]);
  const runs = data?.runs ?? [];
  return (
    <main>
      <header>
        <h1>Runs</h1>
        <label>Status <select value={status} onChange={(e) => setStatus(e.target.value)}>
          {statuses.map((s) => <option key={s} value={s}>{s || "all"}</option>)}
        </select></label>
      </header>
      {error && <p className="warning">Can't reach the server: {error}. Retrying.</p>}
      <table>
        <thead><tr><th>Workflow</th><th>Type</th><th>Status</th><th>Started</th><th>Took</th></tr></thead>
        <tbody>
          {runs.map((r) => (
            <tr key={r.runId}>
              <td><a href={`#/runs/${encodeURIComponent(r.workflowId)}`}>{r.workflowId}</a></td>
              <td>{r.type}</td>
              <td><span className={`status ${r.status}`}>{r.status}</span></td>
              <td>{new Date(r.createdAt).toLocaleString()}</td>
              <td>{r.closedAt ? seconds(Date.parse(r.closedAt) - Date.parse(r.createdAt)) : ""}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {data && runs.length === 0 && <p>No runs{status && ` are ${status}`}.</p>}
    </main>
  );
}

const seconds = (ms: number) => `${(ms / 1000).toFixed(1)} s`;

createRoot(document.getElementById("root")!).render(<App />);
