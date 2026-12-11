import { useEffect, useRef, useState, type ReactNode } from "react";
import { atLeast } from "../stair/knee";
import { useStore, type StoreApi } from "zustand";
import type { RunListItem } from "../../api/types";
import { runStore, type RunState } from "../../store/run";
import { historyStore, type HistoryState } from "../../store/history";
import { recent, running, runsStore, type RunsState } from "../../store/runs";
import { StartForm } from "../control/ControlPanel";
import { STATE_MARK } from "../live/LiveRun";
import { fmt } from "../live/format";

/** How long ago `iso` was, coarsely: "45 s", "12 min", "3 h 5 min", "2 d". */
export function fmtAge(iso: string, nowMs = Date.now()): string {
  const s = Math.max(0, Math.round((nowMs - Date.parse(iso)) / 1000));
  if (!Number.isFinite(s)) return "—";
  if (s < 60) return `${s} s`;
  if (s < 3600) return `${Math.floor(s / 60)} min`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ${Math.floor((s % 3600) / 60)} min`;
  return `${Math.floor(s / 86400)} d`;
}
const when = (iso: string) => iso.slice(0, 16).replace("T", " ");

/**
 * The runs (plan 13): the running ones to attach to, the 10 newest ended ones to open, and
 * "+ New run", which shows the start form. While no run is followed, the newest running run is.
 */
/** `pinned`: the run the page was opened on (`?run=`, a reload or a shared link), kept like one picked here (spec 3.2). */
export function RunPicker({ runs = runsStore, run = runStore, history = historyStore, pollMs = 2000, form, pinned = null }: {
  runs?: StoreApi<RunsState>; run?: StoreApi<RunState>; history?: StoreApi<HistoryState>; pollMs?: number; form?: ReactNode; pinned?: string | null;
}) {
  const list = useStore(runs, (s) => s.runs);
  const statuses = useStore(runs, (s) => s.statuses);
  const error = useStore(runs, (s) => s.error);
  const results = useStore(history, (s) => s.results);
  const runId = useStore(run, (s) => s.runId);
  const endedAt = useStore(run, (s) => s.status?.ended_at ?? null);
  // the run picked here (Attach or Open): never replaced automatically
  const picked = useRef<string | null>(pinned);
  const pick = (id: string) => { picked.current = id; run.getState().follow(id); };
  const [showForm, setShowForm] = useState(false);

  useEffect(() => { runs.getState().start(pollMs); return () => runs.getState().stop(); }, [runs, pollMs]);
  const live = running(list), ended = recent(list);
  // follow the newest running run when none is followed, or when the followed one (not picked
  // here) ended before that run started: a run started elsewhere after this one's end
  const newest = live[0];
  useEffect(() => {
    if (!newest || newest.run_id === runId) return;
    const after = endedAt !== null && Date.parse(newest.started_at) > Date.parse(endedAt);
    if (runId === null || (after && picked.current !== runId)) run.getState().follow(newest.run_id);
  }, [runId, endedAt, newest?.run_id, newest?.started_at, run]);

  const followed = (r: RunListItem) => r.run_id === runId;
  return (
    <aside className="control run-picker" aria-label="Runs">
      <h2>Runs</h2>
      {error && <div className="hint" role="alert">runs unavailable: {error}</div>}

      <div role="group" aria-label="running" className="ctl-group">
        <div className="lbl">Running</div>
        {live.length === 0 ? <div className="hint">no run is going</div> : live.map((r) => {
          const st = statuses[r.run_id];
          const m = STATE_MARK[st?.state ?? r.state];
          return (
            <div key={r.run_id} className="run-row" aria-label={`run ${r.run_id}`}>
              <span style={{ color: m.color }}>{m.mark}</span> <b>{r.profile}</b> {st?.state ?? r.state}{st?.phase ? ` · ${st.phase}` : ""} · {fmtAge(r.started_at)}
              {followed(r) ? <span className="hint"> · attached</span>
                : <button type="button" className="pill" onClick={() => pick(r.run_id)}>Attach</button>}
            </div>
          );
        })}
      </div>

      <div role="group" aria-label="recent" className="ctl-group">
        <div className="lbl">Recent</div>
        {ended.length === 0 ? <div className="hint">no ended run</div> : ended.map((r) => {
          const m = STATE_MARK[r.state];
          const max = results[r.run_id]?.staircase?.max_sustained_per_s;
          return (
            <div key={r.run_id} className="run-row" aria-label={`run ${r.run_id}`}>
              <span style={{ color: m.color }} title={r.state}>{m.mark}</span> <b>{r.profile}</b> {when(r.started_at)}
              {max != null && <span className="hint"> · max {atLeast(max)}</span>}
              {followed(r) ? <span className="hint"> · open</span>
                : <button type="button" className="pill" onClick={() => pick(r.run_id)}>Open</button>}
            </div>
          );
        })}
      </div>

      <div className="actions">
        <button type="button" className="pill" aria-expanded={showForm} onClick={() => setShowForm((v) => !v)}>＋ New run</button>
      </div>
      {showForm && (form ?? <StartForm store={run} />)}
    </aside>
  );
}

