import { DASH, fmt, fmtMs, fmtRate, fmtSeconds } from "../live/format";
import { atLeast, kneeLabel } from "../stair/knee";
import { MAX_SELECTED } from "../../store/history";
import { useHistory } from "../../store/history";
import { fastestProbe, hasCompareFields, probeUs, selColor, slowMachines, stepZeroProbe, volumeGroup, volumeLabel } from "./groups";
import { workerShape, type RunListItem } from "../../api/types";

/** The section of runs from before plan 13 (no staircase). */
export const STEADY = "steady (before plan 13)";

/** One row per run of GET /runs, joined with the cached results, in sections by data volume
 *  (accounts and history per account; runs before plan 13 last); runs without the ask 3 fields show dashes.
 *  `slow`: the staircase runs whose first step's CPU probe marks a slower machine. */
export function RunTable({ slow: slowStep0 = new Set<string>() }: { slow?: Set<string> }) {
  const runs = useHistory((s) => s.runs);
  const results = useHistory((s) => s.results);
  const selected = useHistory((s) => s.selected);
  const select = useHistory((s) => s.select);
  const profile = useHistory((s) => s.filters.profile);
  const shown = profile ? runs.filter((r) => r.profile === profile) : runs;
  const shownResults = Object.fromEntries(shown.map((r) => [r.run_id, results[r.run_id]]));
  const fastest = fastestProbe(shownResults);
  const slow = slowMachines(shownResults);
  // sections: each data volume of the staircase runs, in order of first appearance; the rest last
  const sections = new Map<string, { label: string; runs: RunListItem[] }>();
  for (const r of shown) {
    const res = results[r.run_id];
    const key = res?.staircase ? volumeGroup(res) : STEADY;
    const label = res?.staircase ? volumeLabel(res) : STEADY;
    if (!sections.has(key)) sections.set(key, { label, runs: [] });
    sections.get(key)!.runs.push(r);
  }
  const ordered = [...sections.entries()].sort(([a], [b]) => (a === STEADY ? 1 : 0) - (b === STEADY ? 1 : 0));

  return (
    <section className="card table-card" aria-label="Runs">
      <table>
        <thead><tr>
          <th className="l">sel</th><th className="l">run</th><th>profile</th><th>W</th><th>containers</th><th>accounts</th><th>k</th>
          <th>ledger rows (end)</th><th>median /s</th><th>p5 /s</th><th>p99 accept</th><th>p99 publish</th><th>roll</th><th>CPU probe</th><th>max /s</th><th>knee</th><th>step-0 CPU</th><th>metrics</th><th>result</th>
        </tr></thead>
        {ordered.map(([key, sec]) => (
        <tbody key={key} aria-label={sec.label}>
          <tr className="section"><th colSpan={19} className="l">{sec.label}</th></tr>
          {sec.runs.map((r) => {
            const res = results[r.run_id];
            const ok = hasCompareFields(res) ? res : null;
            const si = selected.indexOf(r.run_id);
            const color = si >= 0 ? selColor(si) : undefined;
            return (
              <tr key={r.run_id} className={si >= 0 ? "sel" : undefined}>
                <td className="l">
                  <input type="checkbox" checked={si >= 0} onChange={() => select(r.run_id)}
                    disabled={si < 0 && selected.length >= MAX_SELECTED}
                    aria-label={`select ${r.run_id}`} style={{ accentColor: color }} />
                </td>
                <td className="l" style={{ color }}>{r.run_id}</td>
                <td>{r.profile}</td>
                <td>{ok ? ok.params.workers : DASH}</td>
                <td>{ok ? workerShape(ok.params).containers : DASH}</td>
                <td>{ok ? fmt(ok.params.accounts) : DASH}</td>
                <td>{ok ? ok.params.commands_per_day : DASH}</td>
                <td>{ok && ok.ledger_rows_end !== null ? ok.ledger_rows_end.toLocaleString("en-US") : DASH}</td>
                <td className="hi">{ok ? fmtRate(ok.headline.published_per_s_median) : DASH}</td>
                <td>{ok ? fmtRate(ok.headline.published_per_s_p5) : DASH}</td>
                <td>{ok ? fmtMs(ok.headline.accept_p99_ms) : DASH}</td>
                <td>{ok ? fmtMs(ok.headline.publish_p99_ms) : DASH}</td>
                <td>{ok ? fmtSeconds(ok.headline.ordinary_roll_s) : DASH}</td>
                <ProbeCell us={probeUs(res)} fastest={fastest} slow={slow.has(r.run_id)} />
                <td className="hi">{res?.staircase?.max_sustained_per_s != null ? atLeast(res.staircase.max_sustained_per_s) : DASH}</td>
                <td>{res?.staircase?.knee ? `${fmt(res.staircase.steps[res.staircase.knee.step]?.offered_per_s)}/s ${kneeLabel(res.staircase.knee)}` : DASH}</td>
                <td>{stepZeroProbe(res) === null ? DASH : <>{fmt(stepZeroProbe(res))} µs{slowStep0.has(r.run_id) ? <> <span className="res-failed">slow</span></> : null}</>}</td>
                <td>{ok ? (ok.metrics.on ? "on" : "off") : DASH}</td>
                <td><a href={`?run=${encodeURIComponent(r.run_id)}`} className={`res-${r.state}`}>{r.state}</a>{res?.staircase && r.state !== "passed" ? <span className="hint"> not passed: not charted</span> : null}</td>
              </tr>
            );
          })}
        </tbody>
        ))}
      </table>
    </section>
  );
}

/** The CPU probe's median while the load ran; "slow" when the machine was slower than the
 *  fastest run shown by more than SLOW_MACHINE_RATIO. */
function ProbeCell({ us, fastest, slow }: { us: number | null; fastest: number | null; slow: boolean }) {
  if (us === null) return <td>{DASH}</td>;
  const ms = `${(us / 1000).toFixed(2)} ms`;
  const title = fastest !== null && us > fastest
    ? `${Math.round((us / fastest - 1) * 100)}% slower than the fastest run shown (${(fastest / 1000).toFixed(2)} ms): the same work took longer, so this run's figures are not comparable`
    : "the fastest machine among the runs shown";
  return <td title={title}>{ms}{slow ? <> <span className="res-failed">slow</span></> : null}</td>;
}
