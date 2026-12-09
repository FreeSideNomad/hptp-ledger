import { DASH, fmt, fmtMs, fmtRate, fmtSeconds } from "../live/format";
import { MAX_SELECTED } from "../../store/history";
import { useHistory } from "../../store/history";
import { hasCompareFields, selColor } from "./groups";
import { workerShape } from "../../api/types";

/** One row per run of GET /runs, joined with the cached results; runs without the ask 3 fields show dashes. */
export function RunTable() {
  const runs = useHistory((s) => s.runs);
  const results = useHistory((s) => s.results);
  const selected = useHistory((s) => s.selected);
  const select = useHistory((s) => s.select);
  const profile = useHistory((s) => s.filters.profile);
  const shown = profile ? runs.filter((r) => r.profile === profile) : runs;

  return (
    <section className="card table-card" aria-label="Runs">
      <table>
        <thead><tr>
          <th className="l">sel</th><th className="l">run</th><th>profile</th><th>W</th><th>containers</th><th>accounts</th><th>k</th>
          <th>ledger rows (end)</th><th>median /s</th><th>p5 /s</th><th>p99 accept</th><th>p99 publish</th><th>roll</th><th>metrics</th><th>result</th>
        </tr></thead>
        <tbody>
          {shown.map((r) => {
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
                <td>{ok ? (ok.metrics.on ? "on" : "off") : DASH}</td>
                <td><a href={`?run=${encodeURIComponent(r.run_id)}`} className={`res-${r.state}`}>{r.state}</a></td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </section>
  );
}
