import { useEffect, useState } from "react";
import { kneeLabel } from "../stair/knee";
import { historyStore, useHistory } from "../../store/history";
import { CAPACITY, capacityMetric, selColor, slowStair, stairKey, stairLabel, type CapacityKey } from "./groups";
import { RunTable } from "./RunTable";
import { Overlay } from "./Overlay";
import { XYChart, type XYSeries } from "../chart/XYChart";
import { DependencyCharts, type StairRun } from "../stair/DependencyCharts";
import { fmt } from "../live/format";
import { isEnded, type Results, type RunListItem } from "../../api/types";

const LINE_COLORS = ["#00e5ff", "#ff2fd0", "#a6ff00", "#ffc400", "#b388ff", "#ff6b3d", "#6f78c8", "#6fc8a2"] as const;

interface Cap { id: string; res: Results; y: number }
/** One series per group, a point per run; several plans on one chart name the plan too. */
function seriesOf(caps: Cap[], group: (r: Results) => string, label: (r: Results) => string, x: (r: Results) => number | null, select: (id: string) => void): XYSeries[] {
  const groups = new Map<string, Cap[]>();
  for (const c of caps) groups.set(group(c.res), [...(groups.get(group(c.res)) ?? []), c]);
  const plans = new Set(caps.map((c) => stairKey(c.res))).size;
  return [...groups.entries()].map(([key, cs], i) => ({
    id: key, color: LINE_COLORS[i % LINE_COLORS.length]!,
    label: plans > 1 ? `${stairLabel(cs[0]!.res)} · ${label(cs[0]!.res)}` : label(cs[0]!.res),
    points: cs.flatMap((c) => {
      const xv = x(c.res), k = c.res.staircase?.knee;
      return xv === null ? [] : [{ x: xv, y: c.y, title: `${c.id}${k ? ` · knee: ${kneeLabel(k)}` : ""}`, onClick: () => select(c.id) }];
    }),
  }));
}

/** The Compare screen (plan 13): capacity against accounts and against history, the selected
 *  runs' curves against offered load, published/s over time, and the runs by data volume. */
export function Compare() {
  const runs = useHistory((s) => s.runs);
  const results = useHistory((s) => s.results);
  const selected = useHistory((s) => s.selected);
  const profile = useHistory((s) => s.filters.profile);
  const [metric, setMetric] = useState<CapacityKey>("max_sustained");
  const [showSlow, setShowSlow] = useState(false);
  const [failed, setFailed] = useState<Record<string, true>>({});

  useEffect(() => { historyStore.getState().loadRuns().catch(() => {}); }, []);
  useEffect(() => {
    for (const r of runs) {
      if (!isEnded(r.state) || results[r.run_id] || failed[r.run_id]) continue;
      historyStore.getState().loadResults(r.run_id).catch(() => setFailed((f) => ({ ...f, [r.run_id]: true })));
    }
  }, [runs, results, failed]);

  const shown = profile ? runs.filter((r) => r.profile === profile) : runs;
  const profiles = [...new Set(runs.map((r) => r.profile))];
  const select = (id: string) => historyStore.getState().select(id);
  const def = CAPACITY.find((m) => m.key === metric)!;

  const stair = shown.flatMap((r: RunListItem) => { const res = results[r.run_id]; return res?.staircase ? [{ item: r, res }] : []; });
  const slow = slowStair(Object.fromEntries(stair.map(({ item, res }) => [item.run_id, res])));
  // the capacity charts: passed runs only, slow machines only when asked
  const caps: Cap[] = stair.flatMap(({ item, res }) => {
    if (item.state !== "passed" || (!showSlow && slow.has(item.run_id))) return [];
    const y = capacityMetric(res, metric);
    return y === null ? [] : [{ id: item.run_id, res, y }];
  });
  const accounts = new Set(caps.map((c) => c.res.params.accounts));
  const rows = new Set(caps.flatMap((c) => (c.res.ledger_rows_start == null ? [] : [c.res.ledger_rows_start])));
  // why nothing is charted: no staircase run, none passed (or all on a slow machine), or none has the metric
  const passed = stair.filter(({ item }) => item.state === "passed" && (showSlow || !slow.has(item.run_id)));
  const none = stair.length === 0 ? "no staircase runs yet"
    : passed.length === 0 ? "no passed staircase run on a comparable machine yet (see show slow runs)"
    : `no passed staircase run has a ${def.label} yet: no step of theirs tracked cleanly (see the step table)`;
  const vsAccounts = seriesOf(caps, (r) => `${stairKey(r)}|${r.params.history_commands_per_account ?? 0}`,
    (r) => `history ${fmt(r.params.history_commands_per_account ?? 0)}/acc`, (r) => r.params.accounts, select);
  const vsHistory = seriesOf(caps, (r) => `${stairKey(r)}|${r.params.accounts}`, (r) => `${fmt(r.params.accounts)} acc`, (r) => r.ledger_rows_start ?? null, select);

  const curves: StairRun[] = selected.flatMap((id, i) => {
    const st = results[id]?.staircase;
    return st ? [{ id, label: id.slice(0, 16), color: selColor(i), stair: st }] : [];
  });
  const pill = (label: string, on: boolean, onClick: () => void) => (
    <button type="button" key={label} className="pill" aria-pressed={on} onClick={onClick}>{label}</button>
  );

  return (
    <div className="history">
      <div className="header">
        <h1><span className="accent">hptp</span>-load <span className="sub">compare</span></h1>
        <span className="mono-muted">{runs.length} runs · {stair.length} staircase · {selected.length} selected</span>
      </div>
      <div className="pills">
        <span className="cap">metric</span>
        {CAPACITY.map((m) => pill(m.label, m.key === metric, () => setMetric(m.key)))}
        {pill(`show slow runs${slow.size ? ` (${slow.size})` : ""}`, showSlow, () => setShowSlow((v) => !v))}
        <span className="cap">profile</span>
        {pill("all", !profile, () => historyStore.getState().setFilter("profile", null))}
        {profiles.map((p) => pill(p, p === profile, () => historyStore.getState().setFilter("profile", p)))}
        <button type="button" className="pill" onClick={() => selected.forEach(select)}>clear selection</button>
      </div>
      <div className="cards">
        <section className="card chart-card">
          <XYChart title="Capacity vs accounts" xLabel="accounts" yLabel={def.label} xScale="log10" yScale="linear"
            series={vsAccounts} formatX={fmt} formatY={def.format}
            emptyText={caps.length === 0 ? none : `every staircase run so far has ${fmt([...accounts][0]!)} accounts: start one with another account count`} />
        </section>
        <section className="card chart-card">
          <XYChart title="Capacity vs history" xLabel="ledger rows when the stair started" yLabel={def.label} xScale="linear" yScale="linear"
            series={vsHistory} formatX={fmt} formatY={def.format}
            emptyText={caps.length === 0 ? none : rows.size === 0 ? "no staircase run says how many ledger rows it started with"
              : `every staircase run so far starts at ${fmt([...rows][0]!)} ledger rows: start one with another history per account`} />
        </section>
      </div>
      <section className="card" aria-label="Curves">
        <div className="cap"><span>selected runs against offered load</span></div>
        {curves.length > 0 ? <DependencyCharts runs={curves} /> : <div className="hint">select staircase runs (a dot or a row) to compare their curves</div>}
      </section>
      <Overlay />
      <RunTable slow={slow} />
    </div>
  );
}
