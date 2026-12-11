import { useEffect, useState, type ReactNode } from "react";
import { atLeast } from "../stair/knee";
import { useStore, type StoreApi } from "zustand";
import { shapeText, type Results } from "../../api/types";
import { historyStore, type HistoryState } from "../../store/history";
import { Findings } from "../live/Findings";
import { DependencyCharts } from "../stair/DependencyCharts";
import { StepTable } from "../stair/StepTable";
import { DASH, fmt, fmtMs } from "../live/format";

const KNEE_TEXT = { throughput: "decided/s fell below 95% of offered", latency: "p99 rose above 3× the first step's", order: "commands waited on their account's previous one" } as const;

/** An ended run (plan 13): what it ran, its headline, the staircase's knee and max sustained, its
 *  throughput and latency against offered load, the step table, and its findings. */
export function RunReport({ id, history = historyStore, children }: { id: string; history?: StoreApi<HistoryState>; children?: (r: Results) => ReactNode }) {
  const r = useStore(history, (s) => s.results[id]);
  const [error, setError] = useState<string | null>(null);
  useEffect(() => {
    setError(null);
    history.getState().loadResults(id).catch((e) => setError(e instanceof Error ? e.message : String(e)));
  }, [id, history]);

  if (!r) {
    return (
      <section className="card report" aria-label="Run report">
        {error ? <div role="alert">results of {id} unavailable: {error}</div> : <div className="hint">loading the results of {id} …</div>}
        <Findings />
      </section>
    );
  }
  const p = r.params, st = r.staircase ?? null, h = r.headline;
  const decided = h.decided_per_s_median ?? null;
  return (
    <section className="card report" aria-label="Run report">
      <div className="cap"><span>{p.profile} · {shapeText(p.shape)}</span><span className="mono-muted">{id}</span></div>
      <dl className="facts">
        <dt>accounts</dt><dd>{fmt(p.accounts)}</dd>
        {p.history_days !== undefined && p.history_days > 0 && <><dt>history</dt><dd>{fmt(p.history_commands_per_account ?? 0)} per account over {p.history_days} day{p.history_days === 1 ? "" : "s"}</dd></>}
        {r.ledger_rows_start != null && <><dt>ledger rows at the stair</dt><dd>{fmt(r.ledger_rows_start)}</dd></>}
        <dt>ledger rows at the end</dt><dd>{fmt(r.ledger_rows_end)}</dd>
        {st && <><dt>max sustained</dt><dd aria-label="max sustained">{st.max_sustained_per_s == null ? DASH : atLeast(st.max_sustained_per_s)}</dd></>}
        {st && <><dt>knee</dt><dd aria-label="knee">{st.knee ? `step ${st.knee.step + 1} (${fmt(st.steps[st.knee.step]?.offered_per_s)}/s): ${KNEE_TEXT[st.knee.reason]}${st.knee.host_cpu ? "; the driver lagged too: host CPU saturated" : ""}` : st.assessed_steps === st.steps.length ? "not reached" : DASH}</dd></>}
        {st && <><dt>steps assessed</dt><dd>{st.assessed_steps} of {st.steps.length}</dd></>}
        {!st && <><dt>decided/s (median)</dt><dd>{fmt(decided)}</dd></>}
        {!st && <><dt>p99 answer</dt><dd>{fmtMs(h.answered_p99_ms ?? h.accept_p99_ms)}</dd></>}
        <dt>published/s (median)</dt><dd>{fmt(h.published_per_s_median)}</dd>
        {r.error && <><dt>error</dt><dd style={{ color: "var(--text-magenta)" }}>{r.error}</dd></>}
      </dl>
      {st && <DependencyCharts runs={[{ id, label: p.profile, color: "#00e5ff", stair: st }]} />}
      {st && <StepTable stair={st} />}
      {children?.(r)}
      <Findings />
    </section>
  );
}
