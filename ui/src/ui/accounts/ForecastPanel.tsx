import { useEffect, useMemo, useRef, useState } from "react";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";
import type { AccountDetail, Forecast, Ledger } from "../../api/ledger";
import { addDays, amountOf, names, plotted } from "./format";

const axis = { stroke: "#9a9fcc", grid: { stroke: "#23234a", width: 1 }, ticks: { stroke: "#23234a" } };

/** [epoch seconds of each day, the position's end-of-day amount]: drawn only. */
export function forecastSeries(f: Forecast, position: string): [number[], Array<number | null>] {
  return [f.days.map((d) => Date.parse(d.day + "T00:00:00Z") / 1000), f.days.map((d) => plotted(amountOf(d.positions, position)))];
}

function Chart({ data, label }: { data: [number[], Array<number | null>]; label: string }) {
  const host = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!host.current) return;
    const u = new uPlot({
      width: host.current.clientWidth || 600, height: 180, legend: { show: false }, cursor: { show: true },
      scales: { x: { time: true } },
      axes: [{ ...axis }, { ...axis, size: 80 }],
      series: [{}, { label, stroke: "#00e5ff", width: 2, points: { show: data[0].length <= 60, size: 4 } }],
    }, data, host.current);
    return () => u.destroy();
  }, [data, label]);
  return <div ref={host} role="img" aria-label={`${label} by day`} />;
}

/** The account rolled forward through the engine's day-end to a future date, persisting
 *  nothing (spec D4): a chart of one position and a table by day. */
export function ForecastPanel({ ledger, account, maxDays }: { ledger: Ledger; account: AccountDetail; maxDays: number }) {
  const [to, setTo] = useState(addDays(account.open_day, 30));
  const [f, setF] = useState<Forecast | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const cols = useMemo(() => names(account.state.positions, ...(f?.days.map((d) => d.positions) ?? [])), [account, f]);
  const [position, setPosition] = useState("balance");
  const data = useMemo(() => (f ? forecastSeries(f, position) : null), [f, position]);

  async function run(e: React.FormEvent) {
    e.preventDefault();
    setBusy(true); setErr(null);
    try { setF(await ledger.forecast(account.id, to)); } catch (x) { setF(null); setErr((x as Error).message); } finally { setBusy(false); }
  }

  return (
    <section className="card acc-wide" aria-label="Forecast">
      <div className="cap"><span>forecast (nothing is saved)</span></div>
      <form className="acc-filters" onSubmit={run}>
        <label>To <input aria-label="Forecast to" type="date" value={to} min={addDays(account.open_day, 1)} max={addDays(account.open_day, maxDays)} onChange={(e) => setTo(e.target.value)} /></label>
        <button type="submit" disabled={busy}>Forecast</button>
        {f && <label>Chart <select aria-label="Chart position" value={position} onChange={(e) => setPosition(e.target.value)}>
          {cols.map((c) => <option key={c} value={c}>{c}</option>)}</select></label>}
      </form>
      {err && <div className="acc-error" role="alert">{err}</div>}
      {f?.failed && <div className="acc-error" role="alert">The day-end of {f.failed.day} would fail: {f.failed.reason}</div>}
      {f && data && <Chart data={data} label={position} />}
      {f && (
        <div className="table-card acc-scroll">
          <table aria-label="Forecast by day">
            <thead><tr><th>day</th><th className="l">postings</th>{cols.map((c) => <th key={c}>{c}</th>)}</tr></thead>
            <tbody>{f.days.map((d) => (
              <tr key={d.day}><td>{d.day}</td>
                <td className="l">{d.postings.map((p) => `${p.transaction_type} ${p.amount}${p.adjustment ? " (adj)" : ""}`).join(", ") || "—"}</td>
                {cols.map((c) => <td key={c}>{amountOf(d.positions, c) ?? "—"}</td>)}</tr>
            ))}</tbody>
          </table>
        </div>
      )}
    </section>
  );
}
