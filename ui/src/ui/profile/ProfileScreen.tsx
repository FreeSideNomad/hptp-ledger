import { useEffect, useState } from "react";
import { historyStore, useHistory } from "../../store/history";
import { useRun } from "../../store/run";
import { isEnded } from "../../api/types";
import { Profile } from "./Profile";

/** The run detail's Profile view: pick an ended run (the followed one first) and read its report. */
export function ProfileScreen() {
  const runs = useHistory((s) => s.runs);
  const followed = useRun((s) => s.runId);
  const [picked, setPicked] = useState<string | null>(null);
  useEffect(() => { historyStore.getState().loadRuns().catch(() => {}); }, []);
  const ended = runs.filter((r) => isEnded(r.state));
  const id = picked ?? followed ?? ended.at(-1)?.run_id ?? null;
  return (
    <div className="history">
      <div className="header">
        <h1><span className="accent">hptp</span>-load <span className="sub">run profile</span></h1>
        <label className="mono-muted">run{" "}
          <select value={id ?? ""} onChange={(e) => setPicked(e.target.value)}>
            {id !== null && !ended.some((r) => r.run_id === id) ? <option value={id}>{id}</option> : null}
            {ended.map((r) => <option key={r.run_id} value={r.run_id}>{r.run_id} · {r.profile} · {r.state}</option>)}
          </select>
        </label>
      </div>
      {id === null ? <p className="mono-muted">no run to show yet</p> : <Profile runId={id} />}
    </div>
  );
}
