import { useCallback, useEffect, useRef, useState } from "react";
import type { AccountDetail as Detail, Ledger, PostingsPage } from "../../api/ledger";
import { amountOf, names } from "./format";
import { ForecastPanel } from "./ForecastPanel";
import { PostingsTable } from "./PostingsTable";
import { PostPanel } from "./PostPanel";

export const POSTINGS_PAGE = 50;

/** One account (spec D6): its header, positions, value-dated days, tonight's pending day-end,
 *  its postings a page at a time; posting with preview, and the forecast. */
export function AccountDetail({ ledger, id, back }: { ledger: Ledger; id: number; back: () => void }) {
  const [a, setA] = useState<Detail | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [befores, setBefores] = useState<Array<number | undefined>>([undefined]);
  const [page, setPage] = useState<PostingsPage | null>(null);
  const [maxDays, setMaxDays] = useState(366);
  const before = befores.at(-1);

  // each load's answers are shown only while it is the latest (a quick Older, Older)
  const latest = useRef(0);
  const load = useCallback(() => {
    const n = ++latest.current;
    const live = () => n === latest.current;
    ledger.account(id).then((d) => { if (live()) { setA(d); setErr(null); } }, (e: Error) => { if (live()) setErr(e.message); });
    ledger.postings(id, before, POSTINGS_PAGE).then((p) => { if (live()) setPage(p); }, (e: Error) => { if (live()) setErr(e.message); });
  }, [ledger, id, before]);
  useEffect(load, [load]);
  useEffect(() => { ledger.product().then((p) => setMaxDays(p.forecast_max_days), () => {}); }, [ledger]);

  if (err && !a) return <div className="acc"><button type="button" onClick={back}>← Accounts</button><div className="card acc-error" role="alert">{err}</div></div>;
  if (!a) return <div className="mono-muted">Loading account {id}…</div>;
  const s = a.state;
  const cols = names(s.positions, ...s.days.map((d) => d.positions), s.pending?.positions);
  return (
    <div className="acc">
      <button type="button" className="acc-back" onClick={back}>← Accounts</button>
      <div className="header">
        <h1><span className="accent">#{a.id}</span> <span className="sub">{a.product} v{a.product_version}</span></h1>
        <span className={`badge ${a.day_end_failed ? "acc-bad" : "acc-good"}`}>{a.day_end_failed ? `day-end failed ${a.day_end_failed}` : "ok"}</span>
      </div>
      <dl className="acc-facts">
        <div><dt>transit</dt><dd>{a.transit_id}</dd></div>
        <div><dt>time zone</dt><dd>{a.time_zone}</dd></div>
        <div><dt>opened</dt><dd>{a.opened_on}</dd></div>
        <div><dt>open day</dt><dd>{a.open_day}</dd></div>
        <div><dt>business date</dt><dd>{a.business_date}</dd></div>
        <div><dt>version</dt><dd>{a.version}</dd></div>
      </dl>
      {a.open_day < a.business_date && <div className="acc-note">Not rolled yet: the open day is {a.open_day}. The next command (or the sweep) closes the days to {a.business_date} first; a preview shows them.</div>}
      {!a.matches && <div className="acc-note">This account's type is not the deployed one: its positions show by number, and preview and forecast are refused.</div>}
      {err && <div className="acc-error" role="alert">{err}</div>}
      <div className="cards">
        <section className="card" aria-label="Positions">
          <div className="cap"><span>positions</span><span>open day {s.open_day}</span></div>
          <table className="ptable"><tbody>{s.positions.map((p) => <tr key={p.name}><th>{p.name}</th><td className="acc-num">{p.amount}</td></tr>)}</tbody></table>
        </section>
        <section className="card" aria-label="Tonight">
          <div className="cap"><span>tonight's day-end</span><span>{s.pending?.day ?? ""}</span></div>
          {s.pending ? <>
            {s.pending.postings.length > 0 ? <PostingsTable postings={s.pending.postings} /> : <div className="mono-muted">no postings</div>}
            <table className="ptable"><tbody>{s.pending.positions.map((p) => <tr key={p.name}><th>{p.name}</th><td className="acc-num">{p.amount}</td></tr>)}</tbody></table>
          </> : <div className="mono-muted">none stored</div>}
        </section>
      </div>
      <section className="card table-card acc-wide" aria-label="Value-dated positions">
        <div className="cap"><span>positions at the start of each value date</span><span>what a back-valued posting rebuilds from</span></div>
        {s.days.length === 0 ? <div className="mono-muted">no value-dated snapshots</div> : (
          <table>
            <thead><tr><th>start of</th>{cols.map((c) => <th key={c}>{c}</th>)}</tr></thead>
            <tbody>{s.days.map((d) => <tr key={d.day}><td>{d.day}</td>{cols.map((c) => <td key={c}>{amountOf(d.positions, c) ?? "—"}</td>)}</tr>)}</tbody>
          </table>
        )}
      </section>
      {a.matches && <PostPanel key={a.id} ledger={ledger} account={a} committed={load} />}
      <section className="card acc-wide" aria-label="Account postings">
        <div className="cap"><span>postings</span></div>
        {page && (page.postings.length ? <PostingsTable postings={page.postings} /> : <div className="mono-muted">no postings</div>)}
        <div className="acc-pager">
          <button type="button" onClick={() => setBefores(befores.slice(0, -1))} disabled={befores.length <= 1}>Newer</button>
          <button type="button" onClick={() => page?.next != null && setBefores([...befores, page.next])} disabled={page?.next == null}>Older</button>
        </div>
      </section>
      {a.matches && <ForecastPanel ledger={ledger} account={a} maxDays={maxDays} />}
    </div>
  );
}
