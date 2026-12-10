import { useEffect, useState } from "react";
import { historyStore, useHistory } from "../../store/history";
import { METRICS, comparableKey, groupLabel, hasCompareFields, metricDef } from "./groups";
import type { ScatterPoint } from "./ScatterChart";
import { ScatterChart } from "./ScatterChart";
import { RunTable } from "./RunTable";
import { Overlay } from "./Overlay";
import { isEnded, workerShape, type Results } from "../../api/types";

/** The run history screen: metric and profile pills, two scatters, the overlay and the table. */
export function History() {
  const runs = useHistory((s) => s.runs);
  const results = useHistory((s) => s.results);
  const selected = useHistory((s) => s.selected);
  const metric = useHistory((s) => s.metric);
  const profile = useHistory((s) => s.filters.profile);
  const reports = useHistory((s) => s.profiles);
  const [failed, setFailed] = useState<Record<string, true>>({});

  useEffect(() => { historyStore.getState().loadRuns().catch(() => {}); }, []);
  useEffect(() => {
    for (const r of runs) {
      if (!isEnded(r.state) || results[r.run_id] || failed[r.run_id]) continue;
      historyStore.getState().loadResults(r.run_id).catch(() => setFailed((f) => ({ ...f, [r.run_id]: true })));
    }
  }, [runs, results, failed]);

  const def = metricDef(metric);
  const fromProfile = def.source === "profile";
  // a profile metric needs each ended run's profile.json; one without it is left out of the charts
  useEffect(() => {
    if (!fromProfile) return;
    for (const r of runs) if (isEnded(r.state) && reports[r.run_id] === undefined) void historyStore.getState().loadProfile(r.run_id);
  }, [fromProfile, runs, reports]);

  const shown = profile ? runs.filter((r) => r.profile === profile) : runs;
  const profiles = [...new Set(runs.map((r) => r.profile))];
  const select = (id: string) => historyStore.getState().select(id);

  const charted = shown.flatMap((r) => { const res = results[r.run_id]; return hasCompareFields(res) ? [{ id: r.run_id, res }] : []; });
  // a run with null for the chosen metric is left out of these charts only
  const valueOf = (id: string, res: Results): number | null => {
    if (!fromProfile) return (res.headline as Record<string, number | null>)[def.key] ?? null;
    const p = reports[id];
    return p ? def.pick!(p) : null;
  };
  const plotted = charted.flatMap(({ id, res }) => { const y = valueOf(id, res); return y === null ? [] : [{ id, res, y }]; });
  // the current run (GET /runs lists it with its live state) has no results yet: not left out
  const settled = shown.filter((r) => isEnded(r.state) && (results[r.run_id] || failed[r.run_id]));
  const leftOut = settled.length - charted.length;
  // a run whose ledger_rows_end is null (not read at the end) is left off the volume chart only
  const points = (axis: "workers" | "volume"): ScatterPoint[] => plotted.flatMap(({ id, res, y }) => {
    const x = axis === "workers" ? workerShape(res.params).total : res.ledger_rows_end; // workers in all
    return x === null ? [] : [{
      id, label: id, group: comparableKey(res, axis), groupLabel: groupLabel(res, axis), x, y,
    }];
  });
  const pill = (label: string, on: boolean, onClick: () => void) => (
    <button type="button" key={label} className="pill" aria-pressed={on} onClick={onClick}>{label}</button>
  );

  return (
    <div className="history">
      <div className="header">
        <h1><span className="accent">hptp</span>-load <span className="sub">run history</span></h1>
        <span className="mono-muted">{runs.length} runs · {selected.length} selected</span>
      </div>
      <div className="pills">
        <span className="cap">metric</span>
        {METRICS.map((m) => pill(m.label, m.key === metric, () => historyStore.getState().setMetric(m.key)))}
        <span className="cap">profile</span>
        {pill("all", !profile, () => historyStore.getState().setFilter("profile", null))}
        {profiles.map((p) => pill(p, p === profile, () => historyStore.getState().setFilter("profile", p)))}
        <button type="button" className="pill" onClick={() => selected.forEach(select)}>clear selection</button>
      </div>
      {leftOut > 0 && <p className="mono-muted">{leftOut} {leftOut === 1 ? "run" : "runs"} left out (no comparison fields)</p>}
      <div className="cards">
        <ScatterChart title={`${def.label} against workers`} xLabel="workers" yLabel={def.label} xScale="log2"
          points={points("workers")} format={def.format} selected={selected} onSelect={select} />
        <ScatterChart title={`${def.label} against data volume`} xLabel="ledger rows (end)" yLabel={def.label} xScale="linear"
          points={points("volume")} format={def.format} selected={selected} onSelect={select} />
      </div>
      <Overlay />
      <RunTable />
    </div>
  );
}
