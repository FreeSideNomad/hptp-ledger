import { useEffect, useState } from "react";
import type { Ledger, ProductAnswer } from "../../api/ledger";

const KNOWN = new Set([
  "name", "version", "positions", "properties", "dates", "rates", "transaction_types", "schedule_types",
  "scheduled_transactions", "triggered_transactions", "instalment", "compatible_versions", "max_back_value_days", "constraints",
]);

type Obj = Record<string, unknown>;
const list = (v: unknown): Obj[] => (Array.isArray(v) ? (v as Obj[]) : []);
const text = (v: unknown): string => (v === null || v === undefined ? "—" : typeof v === "string" ? v : JSON.stringify(v));

/** The deployed account type, read only (spec D7): the product as the engine reads it. */
export function ProductView({ ledger }: { ledger: Ledger }) {
  const [p, setP] = useState<ProductAnswer | null>(null);
  const [err, setErr] = useState<string | null>(null);
  useEffect(() => { ledger.product().then(setP, (e: Error) => setErr(e.message)); }, [ledger]);
  if (err) return <div className="card acc-error" role="alert">The ledger did not answer: {err}</div>;
  if (!p) return <div className="mono-muted">Loading the account type…</div>;
  const t = p.product;
  const unknown = Object.keys(t).filter((k) => !KNOWN.has(k));
  return (
    <div className="acc">
      <div className="header">
        <h1><span className="accent">{t.name}</span> <span className="sub">v{t.version} · account type</span></h1>
        <span className="mono-muted">fingerprint {p.fingerprint.slice(0, 16)}…</span>
      </div>
      <div className="cards">
        <section className="card" aria-label="Positions">
          <div className="cap"><span>positions</span></div>
          <ol className="acc-plain">{list(t.positions).map((n) => <li key={String(n)}>{String(n)}</li>)}</ol>
          {list(t.properties).length > 0 && <><div className="cap"><span>properties</span></div><pre>{JSON.stringify(t.properties, null, 2)}</pre></>}
          {list(t.dates).length > 0 && <><div className="cap"><span>dates</span></div><pre>{JSON.stringify(t.dates, null, 2)}</pre></>}
        </section>
        <section className="card" aria-label="Rates">
          <div className="cap"><span>rates</span></div>
          {list(t.rates).map((r) => (
            <div key={text(r.name)}>
              <div className="acc-sub">{text(r.name)}</div>
              {Object.entries((r.tiers as Record<string, Obj[]>) ?? {}).map(([from, tiers]) => (
                <table key={from} className="ptable">
                  <caption className="mono-muted">from {from}</caption>
                  <thead><tr><th>from</th><th>to</th><th>rate</th></tr></thead>
                  <tbody>{tiers.map((x, i) => <tr key={i}><td>{text(x.from)}</td><td>{text(x.to)}</td><td>{text(x.rate)}</td></tr>)}</tbody>
                </table>
              ))}
            </div>
          ))}
        </section>
        <section className="card" aria-label="Limits">
          <div className="cap"><span>constraints and limits</span></div>
          <table className="ptable"><tbody>
            <tr><th>max back value days</th><td>{text(t.max_back_value_days)}</td></tr>
            <tr><th>request window days</th><td>{p.request_window_days}</td></tr>
            <tr><th>forecast max days</th><td>{p.forecast_max_days}</td></tr>
            <tr><th>compatible versions</th><td>{list(t.compatible_versions).length ? list(t.compatible_versions).join(", ") : "none"}</td></tr>
          </tbody></table>
          {list(t.constraints).map((c) => (
            <div key={text(c.name)} className="acc-rule"><b>{text(c.name)}</b>: <code>{text(c.expression)}</code> → {text(c.reason)}</div>
          ))}
        </section>
      </div>
      <section className="card table-card acc-wide" aria-label="Transaction types">
        <div className="cap"><span>transaction types</span></div>
        <table>
          <thead><tr><th className="l">type</th><th className="l">rules</th><th className="l">validations</th><th className="l">flags</th></tr></thead>
          <tbody>{list(t.transaction_types).map((x) => (
            <tr key={text(x.name)}>
              <td className="l hi">{text(x.name)}</td>
              <td className="l">{list(x.rules).map((r) => (Array.isArray(r) ? `${r[0]} ${r[1]}` : text(r))).join(", ") || "—"}</td>
              <td className="l">{list(x.validations).map((v) => `${text(v.reason)}: ${text(v.expression)}`).join("; ") || "—"}</td>
              <td className="l">{["frozen", "internal", "maximum_precision"].filter((f) => x[f] === true).join(", ") || "—"}</td>
            </tr>
          ))}</tbody>
        </table>
      </section>
      <section className="card table-card acc-wide" aria-label="Schedules">
        <div className="cap"><span>schedules, scheduled and triggered transactions</span></div>
        <table>
          <thead><tr><th className="l">schedule</th><th className="l">frequency</th><th className="l">start</th><th className="l">interval</th><th className="l">end</th><th className="l">adjustment</th></tr></thead>
          <tbody>{list(t.schedule_types).map((s) => (
            <tr key={text(s.name)}><td className="l hi">{text(s.name)}</td><td className="l">{text(s.frequency)}</td>
              <td className="l"><code>{text(s.start_date_expression)}</code></td><td className="l"><code>{text(s.interval_expression)}</code></td>
              <td className="l">{text(s.end_type)}</td><td className="l">{text(s.business_day_adjustment)}</td></tr>
          ))}</tbody>
        </table>
        <table>
          <thead><tr><th className="l">scheduled</th><th className="l">on</th><th className="l">timing</th><th className="l">amount</th></tr></thead>
          <tbody>{list(t.scheduled_transactions).map((s, i) => (
            <tr key={i}><td className="l hi">{text(s.transaction_type)}</td><td className="l">{text(s.schedule)}</td><td className="l">{text(s.timing)}</td><td className="l"><code>{text(s.amount_expression)}</code></td></tr>
          ))}</tbody>
        </table>
        <table>
          <thead><tr><th className="l">triggered by</th><th className="l">generates</th><th className="l">amount</th></tr></thead>
          <tbody>{list(t.triggered_transactions).map((s, i) => (
            <tr key={i}><td className="l hi">{text(s.trigger)}</td><td className="l">{text(s.generated)}</td><td className="l"><code>{text(s.amount_expression)}</code></td></tr>
          ))}</tbody>
        </table>
        {t.instalment !== null && t.instalment !== undefined && <><div className="cap"><span>instalment</span></div><pre>{JSON.stringify(t.instalment, null, 2)}</pre></>}
      </section>
      {unknown.length > 0 && (
        <section className="card acc-wide" aria-label="Other keys">
          <div className="cap"><span>other keys (raw)</span></div>
          <pre>{JSON.stringify(Object.fromEntries(unknown.map((k) => [k, t[k]])), null, 2)}</pre>
        </section>
      )}
    </div>
  );
}
