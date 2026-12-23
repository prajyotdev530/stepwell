import { useEffect, useState } from "react";

export type Run = {
  workflowId: string; runId: string; type: string; queue: string; status: string;
  input: string; result?: string; error?: string; createdAt: string; closedAt?: string;
};
export type HistoryEvent = { seq: string; type: string; commandId?: string; payload: string; createdAt: string };
export type PendingStep = {
  commandId: string; name: string; attempt?: number; workerId?: string; lastError?: string;
};

// The link printed by the demo carries the token after #token=, which browsers never send.
export function readToken(): string {
  const match = location.hash.match(/token=([^&]+)/);
  if (match) {
    sessionStorage.setItem("token", decodeURIComponent(match[1]));
    history.replaceState(null, "", location.pathname);
  }
  return sessionStorage.getItem("token") ?? "";
}

async function call<T>(method: string, body: object): Promise<T> {
  const res = await fetch(`/stepwell.v1.StepwellService/${method}`, {
    method: "POST",
    headers: { "Content-Type": "application/json", Authorization: `Bearer ${readToken()}` },
    body: JSON.stringify(body),
  });
  if (res.status === 401) throw new Error("unauthorized");
  if (!res.ok) throw new Error((await res.json().catch(() => null))?.message ?? res.statusText);
  return res.json();
}

export const listRuns = (status: string) => call<{ runs?: Run[] }>("ListRuns", { status, limit: 100 });
export const getRun = (workflowId: string) => call<{ run: Run; pendingSteps?: PendingStep[] }>("GetRun", { workflowId });
export const getHistory = (workflowId: string) => call<{ events?: HistoryEvent[] }>("GetHistory", { workflowId });

// usePolled loads something every second and keeps the last good answer if a server goes away.
export function usePolled<T>(load: () => Promise<T>, key: string): { data?: T; error?: string } {
  const [state, setState] = useState<{ key: string; data?: T; error?: string }>({ key });
  useEffect(() => {
    let live = true;
    let timer = 0;
    const tick = async () => {
      try {
        const data = await load();
        if (live) setState({ key, data });
      } catch (e) {
        if (live) setState((old) => ({ key, data: old.key === key ? old.data : undefined, error: (e as Error).message }));
      }
      if (live) timer = window.setTimeout(tick, 1000);
    };
    void tick();
    return () => { live = false; window.clearTimeout(timer); };
  }, [key]);
  return state.key === key ? state : {};
}
